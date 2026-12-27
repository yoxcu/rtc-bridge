package sig

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// The caller's FSM tests (SD57-SD63): our endpoint (bob's device 2) dials alice, whose
// devices 1, 3 and 4 answer, accept, decline, as each test plays them, over fake conns.

// syncBuf is a log sink tests read while the endpoint runs.
type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// waitLog waits for a log line holding every one of parts.
func waitLog(t *testing.T, buf *syncBuf, parts ...string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		for _, line := range strings.Split(buf.String(), "\n") {
			if allIn(line, parts) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no log line with %q", parts)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func allIn(s string, parts []string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}

// dialConn is a fake conn that can fail its start or block in its close.
type dialConn struct {
	*fakeConn
	d          *dialHarness
	blockClose atomic.Bool
}

func (c *dialConn) start(remote ConnParams, peer IdentityKey) error {
	c.d.mu.Lock()
	err := c.d.startErr[remote.Ufrag]
	c.d.mu.Unlock()
	if err != nil {
		c.record("start failed " + remote.Ufrag)
		return err
	}
	return c.fakeConn.start(remote, peer)
}

// close, blocking, sends more events than the call's queue holds: on the call's
// goroutine it would never return (SR45).
func (c *dialConn) close() {
	if c.blockClose.Load() {
		for range 200 { // the queue holds 64
			c.emit(connEvent{kind: evICE, state: iceChecking})
		}
	}
	c.fakeConn.close()
}

type dialHarness struct {
	*harness
	conns chan *dialConn
	logs  *syncBuf

	mu        sync.Mutex
	startErr  map[string]error // by the answer's ufrag
	connErr   error            // newConn's, once set
	offerGate chan error       // if set, the offer's Send waits for its result here
	deliver   func(m Message)  // if set, also gets every message sent
}

func newDialHarness(t *testing.T, tm timers) *dialHarness {
	t.Helper()
	d := &dialHarness{conns: make(chan *dialConn, 16), logs: &syncBuf{}, startErr: map[string]error{}}
	log := zerolog.New(io.MultiWriter(zerolog.NewTestWriter(t), d.logs)).Level(zerolog.DebugLevel)
	d.harness = newHarnessCfg(t, tm, log, func(cfg *Config) {
		send := cfg.Send
		cfg.Send = func(ctx context.Context, to Peer, m Message) error {
			d.mu.Lock()
			gate, deliver := d.offerGate, d.deliver
			d.mu.Unlock()
			if gate != nil && m.Kind == KindOffer {
				select {
				case err := <-gate:
					if err != nil {
						return err
					}
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if err := send(ctx, to, m); err != nil {
				return err
			}
			if deliver != nil {
				deliver(m)
			}
			return nil
		}
		cfg.newConn = func(cc connConfig) (connection, error) {
			d.mu.Lock()
			err := d.connErr
			d.mu.Unlock()
			if err != nil {
				return nil, err
			}
			c := &dialConn{fakeConn: &fakeConn{cc: cc, closed: make(chan struct{})}, d: d}
			d.conns <- c
			return c, nil
		}
	})
	return d
}

// dial dials alice with call id id and returns the call and its parent.
func (d *dialHarness) dial(id CallID) (*Call, *dialConn) {
	d.t.Helper()
	d.ep.newID = func() (CallID, error) { return id, nil } // read by Dial, on this goroutine
	c, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, false, nil)
	if err != nil {
		d.t.Fatal(err)
	}
	return c, d.conn()
}

func (d *dialHarness) conn() *dialConn {
	d.t.Helper()
	select {
	case f := <-d.conns:
		return f
	case <-time.After(2 * time.Second):
		d.t.Fatal("no connection")
		return nil
	}
}

func (d *dialHarness) noConn() {
	d.t.Helper()
	select {
	case f := <-d.conns:
		d.t.Fatalf("unexpected connection for device %d", f.cc.device)
	case <-time.After(50 * time.Millisecond):
	}
}

func answerMsg(id CallID, ufrag string) Message {
	return Message{Kind: KindAnswer, CallID: id, Destination: ourDev,
		Opaque: encodeOfferAnswer(ConnParams{PublicKey: make([]byte, 32), Ufrag: ufrag, Pwd: "x"})}
}

func devUfrag(dev DeviceID) string { return fmt.Sprintf("dev%d", dev) }

// answer plays device dev's answer.
func (d *dialHarness) answer(id CallID, dev DeviceID) {
	d.ep.Receive(fromAlice(dev), answerMsg(id, devUfrag(dev)))
}

// waitHistory waits for f's history to hold s.
func waitHistory(t *testing.T, f *fakeConn, s string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !slices.Contains(f.history(), s) {
		if time.Now().After(deadline) {
			t.Fatalf("conn of device %d: no %q in %q", f.cc.device, s, f.history())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func hasCall(f *fakeConn, s string) bool { return slices.Contains(f.history(), s) }

// forked dials and has devices 1 (the parent) and 3 (a child) answer and connect, and
// device 4 answer without connecting: the state most tests start from.
func (d *dialHarness) forked(id CallID) (c *Call, p, c3, c4 *dialConn) {
	d.t.Helper()
	c, p = d.dial(id)
	d.answer(id, 1)
	waitHistory(d.t, p.fakeConn, "start dev1")
	d.answer(id, 3)
	c3 = d.conn()
	waitHistory(d.t, c3.fakeConn, "start dev3")
	d.answer(id, 4)
	c4 = d.conn()
	waitHistory(d.t, c4.fakeConn, "start dev4")
	p.emit(connEvent{kind: evICE, state: iceConnected})
	c3.emit(connEvent{kind: evICE, state: iceConnected})
	waitClosed(d.t, c.Connected(), "Connected")
	sync1(d.t, c)
	return c, p, c3, c4
}

// sync1 waits until the call's goroutine ran what is queued before it.
func sync1(t *testing.T, c *Call) {
	t.Helper()
	done := make(chan struct{})
	if !c.exec(func() { close(done) }) {
		return
	}
	waitClosed(t, done, "the call's goroutine")
}

func acceptOn(f *dialConn, id CallID) {
	f.emit(connEvent{kind: evData, data: dataMessage{accepted: &dataAccepted{id: ptr(uint64(id))}, seqnum: ptr[uint64](1)}})
}

// hangupsSent is the signalling hangups sent, as "type device" strings.
func (d *dialHarness) hangupsSent() []string {
	var out []string
	for _, m := range d.net.all() {
		if m.Kind == KindHangup {
			if m.Destination != 0 {
				out = append(out, fmt.Sprintf("%s %d to %d", m.Hangup, m.HangupDevice, m.Destination))
			} else {
				out = append(out, fmt.Sprintf("%s %d", m.Hangup, m.HangupDevice))
			}
		}
	}
	return out
}

// waitHangups waits for the call's last message to have gone out and returns the
// signalling hangups.
func (d *dialHarness) waitHangups(c *Call) []string {
	d.t.Helper()
	waitDone(d.t, c)
	return d.hangupsSent()
}

// rtpHangups is f's RTP data hangups.
func rtpHangups(f *fakeConn) []string {
	var out []string
	for _, s := range f.history() {
		if rest, ok := strings.CutPrefix(s, "hangup "); ok {
			out = append(out, rest)
		}
	}
	return out
}

// checkSentRule is SD61's rule for an outgoing call.
func checkSentRule(t *testing.T, e End) {
	t.Helper()
	want := !(e.Kind == EndRemote || e.Kind == EndReplaced || strings.HasPrefix(e.Reason, "offer not sent"))
	if e.SentHangup != want {
		t.Fatalf("SentHangup %v for %+v, want %v", e.SentHangup, e, want)
	}
}

func notEnded(t *testing.T, c *Call) {
	t.Helper()
	select {
	case <-c.Ended():
		t.Fatalf("ended: %+v", c.End())
	case <-time.After(100 * time.Millisecond):
	}
}

// With Config.Video the offer says whether it is a video call, as Dial was told.
func TestDialVideo(t *testing.T) {
	d := newDialHarness(t, testTimers)
	d.ep.cfg.Video = true
	for _, video := range []bool{true, false} {
		c, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, video, nil)
		if err != nil {
			t.Fatal(err)
		}
		if m := d.waitSent(KindOffer); m.Video != video || c.Video() != video {
			t.Errorf("dialled with video %v: the offer has %v, the call %v", video, m.Video, c.Video())
		}
		c.Hangup("bye")
		waitDone(t, c)
	}
}

func cand(f *dialConn, line string) {
	f.emit(connEvent{kind: evCandidate, opaque: encodeICEUpdate(iceUpdate{sdp: ptr(line)})})
}

// The offer goes first and is broadcast; the parent's candidates are broadcast, a
// child's targeted at its device.
func TestDialOfferAndCandidates(t *testing.T) {
	d := newDialHarness(t, testTimers)
	if _, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, true, nil); !errors.Is(err, ErrNoVideo) {
		t.Fatalf("a video dial without Config.Video: %v", err)
	}
	c, p := d.dial(0x100)
	offer := d.waitSent(KindOffer)
	if offer.CallID != 0x100 || offer.Destination != 0 || offer.Video {
		t.Fatalf("offer %+v", offer)
	}
	if v4, err := ParseOffer(offer.Opaque); err != nil || v4.Ufrag != "ufrg" {
		t.Fatalf("%+v %v", v4, err)
	}
	if p.cc.role != roleCaller || p.cc.device != 0 || p.cc.local == nil || p.cc.identity != ident(100) {
		t.Fatalf("parent config %+v", p.cc)
	}
	if in := c.Info(); in.Offered.IsZero() || !in.Proceeded.IsZero() || in.OfferAge != 0 {
		t.Fatalf("%+v", in)
	}
	if c.ID() != 0x100 || c.Peer().ACI != aliceACI || c.PeerDevice() != 0 || c.Remote().Ufrag != "" {
		t.Fatalf("%v %v %v %+v", c.ID(), c.Peer(), c.PeerDevice(), c.Remote())
	}
	if err := c.Proceed(); !errors.Is(err, errNotIncoming) {
		t.Fatalf("Proceed: %v", err)
	}
	if err := c.Accept(); !errors.Is(err, errNotIncoming) {
		t.Fatalf("Accept: %v", err)
	}
	cand(p, hostLine)
	if m := d.waitSent(KindICE); m.Destination != 0 {
		t.Fatalf("parent ICE to %d", m.Destination)
	}
	d.answer(0x100, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	if p.startPeer() != alice.Identity {
		t.Fatal("the parent's start did not take the answer's identity")
	}
	d.answer(0x100, 3)
	ch := d.conn()
	waitHistory(t, ch.fakeConn, "start dev3")
	cand(ch, hostLine)
	if m := d.waitSent(KindICE); m.Destination != 3 {
		t.Fatalf("child ICE to %d", m.Destination)
	}
	cand(p, relayLine) // still broadcast once bound
	if m := d.waitSent(KindICE); m.Destination != 0 {
		t.Fatalf("bound parent ICE to %d", m.Destination)
	}
	if in := c.Info(); in.Proceeded.IsZero() {
		t.Fatalf("Proceeded not set: %+v", in)
	}
	c.Hangup("bye")
	e := waitDone(t, c)
	if e.Kind != EndLocal || e.Reason != "bye" {
		t.Fatalf("%+v", e)
	}
	checkSentRule(t, e)
	if h := d.hangupsSent(); !slices.Equal(h, []string{"normal 0"}) {
		t.Fatalf("hangups %q", h)
	}
}

// The first answer binds the parent; a second device gets a child with the same local; a
// repeated answer is a no-op; ICE before an answer is kept and replayed.
func TestDialAnswers(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(0x100)
	d.ep.Receive(fromAlice(3), iceMsg(0x100, hostLine, relayLine)) // before 3's answer
	d.answer(0x100, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	d.answer(0x100, 1)
	d.noConn()
	d.answer(0x100, 3)
	ch := d.conn()
	if ch.cc.local != p.cc.local || ch.cc.device != 3 || ch.cc.role != roleCaller {
		t.Fatalf("child config %+v", ch.cc)
	}
	waitHistory(t, ch.fakeConn, "add relay")
	if got := strings.Join(ch.history(), ";"); got != "start dev3;add host;add relay" {
		t.Fatalf("child %q", got)
	}
	d.ep.Receive(fromAlice(1), iceMsg(0x100, hostLine))
	d.ep.Receive(fromAlice(3), iceMsg(0x100, relayLine))
	waitHistory(t, p.fakeConn, "add host")
	sync1(t, c)
	if got := strings.Join(p.history(), ";"); got != "start dev1;add host" {
		t.Fatalf("parent %q", got)
	}
	if len(ch.history()) != 4 {
		t.Fatalf("child %q", ch.history())
	}
	d.answer(0x100, 3) // a repeat after the child: nothing new
	d.noConn()
	if !strings.Contains(d.logs.String(), "signal answer repeated") {
		t.Fatal("no repeat line")
	}
	c.Hangup("bye")
	waitDone(t, c)
}

// An answer whose sender has no identity key is ignored with a Warn; the device can
// still answer with one.
func TestDialAnswerWithoutIdentity(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(0x100)
	d.ep.Receive(Envelope{From: Peer{ACI: aliceACI}, FromDevice: 1}, answerMsg(0x100, "dev1"))
	waitLog(t, d.logs, `"level":"warn"`, "no identity key")
	if len(p.history()) != 0 {
		t.Fatalf("%q", p.history())
	}
	d.answer(0x100, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	c.Hangup("bye")
	waitDone(t, c)
}

// Accept on device 3: ACCEPTED(3) by RTP data to the connected others and once by
// broadcast, the losers closed, media on 3 only, Accepted, PeerDevice 3.
func TestDialAcceptWins(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p, c3, c4 := d.forked(0x100)
	acceptOn(c3, 0x100)
	waitClosed(t, c.Accepted(), "Accepted")
	if c.PeerDevice() != 3 || c.Remote().Ufrag != "dev3" {
		t.Fatalf("peer device %d, remote %+v", c.PeerDevice(), c.Remote())
	}
	waitClosed(t, p.closed, "parent closed")
	waitClosed(t, c4.closed, "device 4 closed")
	if got := rtpHangups(p.fakeConn); !slices.Equal(got, []string{"accepted 3"}) {
		t.Fatalf("parent RTP data hangups %q", got)
	}
	if got := rtpHangups(c4.fakeConn); len(got) != 0 {
		t.Fatalf("device 4 (not connected) got %q", got)
	}
	if !hasCall(c3.fakeConn, "media") || hasCall(p.fakeConn, "media") || hasCall(c4.fakeConn, "media") {
		t.Fatalf("media: 3 %q, 1 %q, 4 %q", c3.history(), p.history(), c4.history())
	}
	waitLog(t, d.logs, "signal hangup sent", `"type":"accepted"`)
	if h := d.hangupsSent(); !slices.Equal(h, []string{"accepted 3"}) {
		t.Fatalf("hangups %q", h)
	}
	waitLog(t, d.logs, "signal accepted by the callee", `"device":3`, "after_offer_ms")
	if in := c.Info(); in.Accepted.IsZero() || in.Accepted.Before(in.Connected) {
		t.Fatalf("%+v", in)
	}
	// Our end after the accept: NORMAL on 3 by RTP data and broadcast.
	c.Hangup("bye")
	e := waitDone(t, c)
	checkSentRule(t, e)
	if got := rtpHangups(c3.fakeConn); !slices.Equal(got, []string{"normal 0"}) {
		t.Fatalf("winner RTP data hangups %q", got)
	}
	if h := d.hangupsSent(); !slices.Equal(h, []string{"accepted 3", "normal 0"}) {
		t.Fatalf("hangups %q", h)
	}
	waitClosed(t, c3.closed, "winner closed")
}

// Info shows the first connected leg's pair and diagnosis before the accept and only the
// winner's after it, never a loser's (SD59).
func TestDialInfoFollowsWinner(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p, c3, _ := d.forked(0x100)
	p.emit(connEvent{kind: evPair, local: "host udp4", remote: "srflx udp4"})
	p.emit(connEvent{kind: evDiagnosis, text: diagIdentitiesSwapped})
	sync1(t, c)
	if in := c.Info(); in.Local != "host udp4" || in.Remote != "srflx udp4" || in.KeyDiagnosis != diagIdentitiesSwapped {
		t.Fatalf("before the accept: %+v", in)
	}
	acceptOn(c3, 0x100)
	waitClosed(t, c.Accepted(), "Accepted")
	sync1(t, c)
	if in := c.Info(); in.Local != "" || in.Remote != "" || in.KeyDiagnosis != "" {
		t.Fatalf("at the win, a loser's info is kept: %+v", in)
	}
	c3.emit(connEvent{kind: evPair, local: "relay udp4", remote: "host udp4"})
	sync1(t, c)
	if in := c.Info(); in.Local != "relay udp4" || in.Remote != "host udp4" {
		t.Fatalf("after the winner's pair: %+v", in)
	}
	c.Hangup("bye")
	waitDone(t, c)
}

// The parent's device wins: its broadcast ICE stays, a child's targeted ICE is dropped,
// and the ACCEPTED goes ahead of the ICE (SD58).
func TestDialParentWinsDropsLosersICE(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p, c3, _ := d.forked(0x100)
	// A slow send keeps the first candidate in flight while the rest queue behind it.
	d.net.delay = 150 * time.Millisecond
	cand(p, hostLine)
	time.Sleep(20 * time.Millisecond)
	cand(c3, hostLine)
	cand(p, relayLine)
	acceptOn(p, 0x100)
	waitClosed(t, c.Accepted(), "Accepted")
	deadline := time.Now().Add(2 * time.Second)
	for len(d.hangupsSent()) == 0 || len(d.net.all()) < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("sent %s", d.net.kinds())
		}
		time.Sleep(10 * time.Millisecond)
	}
	var order []string
	for _, m := range d.net.all()[1:] {
		order = append(order, fmt.Sprintf("%s>%d", m.Kind, m.Destination))
	}
	if got := strings.Join(order, ","); got != "ice>0,hangup>0,ice>0" {
		t.Fatalf("after the offer: %s", got)
	}
	// The winning parent's later candidates stay broadcast.
	n := len(d.net.all())
	cand(p, hostLine)
	for len(d.net.all()) == n {
		if time.Now().After(deadline) {
			t.Fatal("the winner's candidate was not sent")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if m := d.net.all()[n]; m.Kind != KindICE || m.Destination != 0 {
		t.Fatalf("%+v", m)
	}
	c.Hangup("bye")
	waitDone(t, c)
}

// An accept before its leg's connect is parked: no win until the connect. Connected
// closes at the first connect, accepted or not.
func TestDialAcceptBeforeConnect(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(0x100)
	d.answer(0x100, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	d.answer(0x100, 3)
	c3 := d.conn()
	waitHistory(t, c3.fakeConn, "start dev3")
	acceptOn(c3, 0x100)
	acceptOn(c3, 0x100) // the callee re-sends it every second
	select {
	case <-c.Accepted():
		t.Fatal("accepted before the connect")
	case <-time.After(50 * time.Millisecond):
	}
	if in := c.Info(); !in.Connected.IsZero() {
		t.Fatalf("%+v", in)
	}
	p.emit(connEvent{kind: evICE, state: iceConnected}) // device 1 rings with media ready
	waitClosed(t, c.Connected(), "Connected")
	select {
	case <-c.Accepted():
		t.Fatal("device 1's connect accepted device 3's call")
	case <-time.After(50 * time.Millisecond):
	}
	if in := c.Info(); in.Connected.IsZero() {
		t.Fatalf("%+v", in)
	}
	c3.emit(connEvent{kind: evICE, state: iceConnected})
	waitClosed(t, c.Accepted(), "Accepted")
	if c.PeerDevice() != 3 {
		t.Fatal(c.PeerDevice())
	}
	waitClosed(t, p.closed, "parent closed") // after its ACCEPTED
	if got := rtpHangups(p.fakeConn); !slices.Equal(got, []string{"accepted 3"}) {
		t.Fatalf("parent %q", got)
	}
	c.Hangup("bye")
	waitDone(t, c)
	if got := rtpHangups(c3.fakeConn); !slices.Equal(got, []string{"normal 0"}) {
		t.Fatalf("winner %q", got)
	}
}

// The winner offers again (ReCall) while its accept is being processed, with PeerDevice
// and Remote polled meanwhile: EndReplaced, silent, and -race clean.
func TestDialRecallRace(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(0x100)
	d.answer(0x100, 1)
	waitHistory(t, p.fakeConn, "start dev1")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = c.PeerDevice(), c.Remote()
				runtime.Gosched()
			}
		}
	})
	p.emit(connEvent{kind: evICE, state: iceConnected})
	acceptOn(p, 0x100)
	d.ep.Receive(fromAlice(1), offerMsg(0x200))
	e := waitDone(t, c)
	close(stop)
	wg.Wait()
	if e.Kind != EndReplaced {
		t.Fatalf("%+v", e)
	}
	checkSentRule(t, e)
	if h := d.hangupsSent(); !slices.Equal(h, []string{"accepted 1"}) {
		t.Fatalf("hangups %q", h)
	}
	if in := d.incoming(); in.ID() != 0x200 {
		t.Fatal(in.ID())
	}
}

// Every row of SD60's table, with what each end sent (SD61).
func TestDialReceived(t *testing.T) {
	type row struct {
		name     string
		accepted bool // on device 3 first
		act      func(d *dialHarness, p, c3 *dialConn)
		want     EndKind // 0 = ignored
		device   DeviceID
		via      string
		sent     []string // signalling hangups after the accept's
		rtp1     []string // RTP data hangups on device 1's leg
		rtp3     []string // on device 3's
	}
	sig := func(dev DeviceID, typ HangupType, hdev DeviceID) func(d *dialHarness, p, c3 *dialConn) {
		return func(d *dialHarness, _, _ *dialConn) { d.ep.Receive(fromAlice(dev), hangupMsg(0x100, typ, hdev)) }
	}
	rtp := func(on func(p, c3 *dialConn) *dialConn, typ HangupType) func(d *dialHarness, p, c3 *dialConn) {
		return func(_ *dialHarness, p, c3 *dialConn) {
			h := &dataHangup{id: ptr[uint64](0x100), typ: ptr(int32(typ))}
			on(p, c3).emit(connEvent{kind: evData, data: dataMessage{hangup: h, seqnum: ptr[uint64](9)}})
		}
	}
	busy := func(dev DeviceID) func(d *dialHarness, p, c3 *dialConn) {
		return func(d *dialHarness, _, _ *dialConn) {
			d.ep.Receive(fromAlice(dev), Message{Kind: KindBusy, CallID: 0x100, Destination: ourDev})
		}
	}
	on1 := func(p, _ *dialConn) *dialConn { return p }
	on3 := func(_, c3 *dialConn) *dialConn { return c3 }
	rows := []row{
		{"normal from 1", false, sig(1, HangupNormal, 0), EndDeclined, 1, "signalling", []string{"declined 1"}, nil, []string{"declined 1"}},
		{"normal from 4, never connected", false, sig(4, HangupNormal, 0), EndDeclined, 4, "signalling", []string{"declined 4"}, []string{"declined 4"}, []string{"declined 4"}},
		{"normal from 5, never answered", false, sig(5, HangupNormal, 0), EndDeclined, 5, "signalling", []string{"declined 5"}, []string{"declined 5"}, []string{"declined 5"}},
		{"normal from 3 by rtp data", false, rtp(on3, HangupNormal), EndDeclined, 3, "rtp data", []string{"declined 3"}, []string{"declined 3"}, nil},
		{"need permission from 3", false, sig(3, HangupNeedPermission, 0), EndNeedPermission, 3, "signalling", []string{"need_permission 3"}, []string{"need_permission 3"}, nil},
		{"need permission from 1 by rtp data", false, rtp(on1, HangupNeedPermission), EndNeedPermission, 1, "rtp data", []string{"need_permission 1"}, nil, []string{"need_permission 1"}},
		{"accepted from 1", false, sig(1, HangupAccepted, 1), EndRemote, 0, "signalling", nil, nil, nil},
		{"declined from 1", false, sig(1, HangupDeclined, 1), EndRemote, 0, "signalling", nil, nil, nil},
		{"busy hangup from 3", false, sig(3, HangupBusy, 3), EndRemote, 0, "signalling", nil, nil, nil},
		{"busy from 3", false, busy(3), EndBusy, 3, "", []string{"busy 3"}, []string{"busy 3"}, nil},
		{"busy from 4", false, busy(4), EndBusy, 4, "", []string{"busy 4"}, []string{"busy 4"}, []string{"busy 4"}},
		{"after: normal from the winner", true, sig(3, HangupNormal, 0), EndRemote, 0, "signalling", nil, nil, nil},
		{"after: normal from the winner by rtp data", true, rtp(on3, HangupNormal), EndRemote, 0, "rtp data", nil, nil, nil},
		{"after: need permission from the winner", true, sig(3, HangupNeedPermission, 0), EndRemote, 0, "signalling", nil, nil, nil},
		{"after: accepted from the winner", true, sig(3, HangupAccepted, 3), EndRemote, 0, "signalling", nil, nil, nil},
		{"after: normal from a loser", true, sig(1, HangupNormal, 0), 0, 0, "", nil, nil, nil},
		{"after: need permission from a loser", true, sig(4, HangupNeedPermission, 0), 0, 0, "", nil, nil, nil},
		{"after: busy from the winner", true, busy(3), 0, 0, "", nil, nil, nil},
		{"after: busy from a loser", true, busy(1), 0, 0, "", nil, nil, nil},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			d := newDialHarness(t, testTimers)
			c, p, c3, _ := d.forked(0x100)
			var before []string
			if r.accepted {
				acceptOn(c3, 0x100)
				waitClosed(t, c.Accepted(), "Accepted")
				waitLog(t, d.logs, "signal hangup sent", `"type":"accepted"`)
				before = []string{"accepted 3"}
			}
			r.act(d, p, c3)
			if r.want == 0 {
				notEnded(t, c)
				if h := d.hangupsSent(); !slices.Equal(h, before) {
					t.Fatalf("hangups %q", h)
				}
				c.Hangup("test over")
				waitDone(t, c)
				return
			}
			e := waitDone(t, c)
			if e.Kind != r.want || e.Device != r.device || e.Via != r.via {
				t.Fatalf("%+v", e)
			}
			checkSentRule(t, e)
			if h := d.hangupsSent(); !slices.Equal(h, append(before, r.sent...)) {
				t.Fatalf("hangups %q, want %q", h, append(before, r.sent...))
			}
			p1 := rtpHangups(p.fakeConn)
			if r.accepted {
				p1 = p1[1:] // the accept's ACCEPTED 3
			}
			if !slices.Equal(p1, r.rtp1) || !slices.Equal(rtpHangups(c3.fakeConn), r.rtp3) {
				t.Fatalf("RTP data hangups: 1 %q, 3 %q", p1, rtpHangups(c3.fakeConn))
			}
		})
	}
}

// After the accept a loser's accept, answer, ICE, events and hangups, and a late Busy
// from anyone, change nothing.
func TestDialLateLosers(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p, c3, c4 := d.forked(0x100)
	acceptOn(c3, 0x100)
	waitClosed(t, c.Accepted(), "Accepted")
	waitClosed(t, p.closed, "parent closed")
	// Events of a closed loser still reach the call: they are dropped.
	acceptOn(p, 0x100)
	p.emit(connEvent{kind: evData, data: dataMessage{hangup: &dataHangup{id: ptr[uint64](0x100), typ: ptr[int32](0)}}})
	p.emit(connEvent{kind: evICE, state: iceFailed})
	c4.emit(connEvent{kind: evICE, state: iceConnected})
	cand(p, hostLine)
	d.answer(0x100, 5)
	d.ep.Receive(fromAlice(1), iceMsg(0x100, hostLine))
	d.ep.Receive(fromAlice(4), hangupMsg(0x100, HangupNormal, 0))
	d.ep.Receive(fromAlice(1), Message{Kind: KindBusy, CallID: 0x100})
	d.ep.Receive(fromAlice(3), Message{Kind: KindBusy, CallID: 0x100})
	notEnded(t, c)
	d.noConn()
	if c.PeerDevice() != 3 {
		t.Fatal(c.PeerDevice())
	}
	waitLog(t, d.logs, "signal answer ignored: the call is accepted")
	waitLog(t, d.logs, "signal busy ignored: the call is accepted")
	waitLog(t, d.logs, "signal hangup ignored", `"why":"another device"`)
	for _, m := range d.net.all() {
		if m.Kind == KindICE {
			t.Fatalf("a closed loser's candidate went out: %+v", m)
		}
	}
	c.Hangup("bye")
	e := waitDone(t, c)
	if e.Kind != EndLocal {
		t.Fatalf("%+v", e)
	}
	if h := d.hangupsSent(); !slices.Equal(h, []string{"accepted 3", "normal 0"}) {
		t.Fatalf("hangups %q", h)
	}
}

// SD61's ends that send NORMAL to every device: by RTP data on every connected leg and
// once by broadcast.
func TestDialEndsSendNormal(t *testing.T) {
	short := testTimers
	short.ring = 300 * time.Millisecond
	for _, r := range []struct {
		name   string
		tm     timers
		accept bool
		end    func(d *dialHarness, c *Call, c3 *dialConn)
		kind   EndKind
		reason string
		rtp    bool // NORMAL by RTP data on 1 and 3 (before) or 3 (after)
	}{
		{"hangup before the accept", testTimers, false, func(_ *dialHarness, c *Call, _ *dialConn) { c.Hangup("cancelled") }, EndLocal, "cancelled", true},
		{"drop before the accept", testTimers, false, func(_ *dialHarness, c *Call, _ *dialConn) { c.Drop("error") }, EndDropped, "error", true},
		{"ring timeout", short, false, func(*dialHarness, *Call, *dialConn) {}, EndTimeout, "", true},
		{"endpoint closed", testTimers, false, func(d *dialHarness, _ *Call, _ *dialConn) { d.ep.Close() }, EndDropped, "shutdown", true},
		{"hangup after the accept", testTimers, true, func(_ *dialHarness, c *Call, _ *dialConn) { c.Hangup("bye") }, EndLocal, "bye", true},
		{"drop after the accept", testTimers, true, func(_ *dialHarness, c *Call, _ *dialConn) { c.Drop("error") }, EndDropped, "error", true},
		{"endpoint closed after the accept", testTimers, true, func(d *dialHarness, _ *Call, _ *dialConn) { d.ep.Close() }, EndDropped, "shutdown", true},
		{"the winner's ICE fails", testTimers, true, func(_ *dialHarness, _ *Call, c3 *dialConn) {
			c3.emit(connEvent{kind: evICE, state: iceFailed})
		}, EndICEFailed, "", false},
	} {
		t.Run(r.name, func(t *testing.T) {
			d := newDialHarness(t, r.tm)
			c, p, c3, c4 := d.forked(0x100)
			var before []string
			if r.accept {
				acceptOn(c3, 0x100)
				waitClosed(t, c.Accepted(), "Accepted")
				waitLog(t, d.logs, "signal hangup sent", `"type":"accepted"`)
				before = []string{"accepted 3"}
			}
			r.end(d, c, c3)
			e := waitDone(t, c)
			if e.Kind != r.kind || e.Reason != r.reason {
				t.Fatalf("%+v", e)
			}
			checkSentRule(t, e)
			if h := d.hangupsSent(); !slices.Equal(h, append(before, "normal 0")) {
				t.Fatalf("hangups %q", h)
			}
			want3 := []string(nil)
			if r.rtp {
				want3 = []string{"normal 0"}
			}
			if got := rtpHangups(c3.fakeConn); !slices.Equal(got, want3) {
				t.Fatalf("device 3 RTP data %q", got)
			}
			if !r.accept && !slices.Equal(rtpHangups(p.fakeConn), []string{"normal 0"}) {
				t.Fatalf("device 1 RTP data %q", rtpHangups(p.fakeConn))
			}
			if got := rtpHangups(c4.fakeConn); len(got) != 0 {
				t.Fatalf("device 4 (not connected) %q", got)
			}
			for _, f := range []*dialConn{p, c3, c4} {
				waitClosed(t, f.closed, fmt.Sprintf("device %d closed", f.cc.device))
			}
		})
	}
}

// A failed offer send: Dial's error, the call ended silently, nothing else sent though
// the parent's candidates were queued behind the offer.
func TestDialOfferSendFails(t *testing.T) {
	d := newDialHarness(t, testTimers)
	gate := make(chan error)
	d.offerGate = gate
	d.ep.newID = func() (CallID, error) { return 0x100, nil }
	type result struct {
		c   *Call
		err error
	}
	res := make(chan result, 1)
	go func() {
		c, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, false, nil)
		res <- result{c, err}
	}()
	p := d.conn()
	cand(p, hostLine)
	cand(p, relayLine)
	time.Sleep(30 * time.Millisecond)
	gate <- errors.New("no route")
	r := <-res
	if r.c != nil || r.err == nil || !strings.Contains(r.err.Error(), "offer not sent: no route") {
		t.Fatalf("%v %v", r.c, r.err)
	}
	waitClosed(t, p.closed, "parent closed")
	time.Sleep(50 * time.Millisecond)
	if n := len(d.net.all()); n != 0 {
		t.Fatalf("sent %s", d.net.kinds())
	}
	if h := rtpHangups(p.fakeConn); len(h) != 0 {
		t.Fatalf("%q", h)
	}
	waitLog(t, d.logs, "signal call ended", "offer not sent: no route", `"sent_hangup":false`)
}

// ctx ends while the offer is being sent: Drop("interrupted"), whose NORMAL follows the
// offer.
func TestDialInterrupted(t *testing.T) {
	d := newDialHarness(t, testTimers)
	gate := make(chan error, 1)
	d.offerGate = gate
	d.ep.newID = func() (CallID, error) { return 0x100, nil }
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() {
		_, err := d.ep.Dial(ctx, Peer{ACI: aliceACI}, false, nil)
		res <- err
	}()
	p := d.conn()
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	gate <- nil
	waitClosed(t, p.closed, "parent closed")
	waitLog(t, d.logs, "signal call ended", "dropped: interrupted", `"sent_hangup":true`)
	if d.net.kinds() != "offer,hangup" || !slices.Equal(d.hangupsSent(), []string{"normal 0"}) {
		t.Fatalf("sent %s", d.net.kinds())
	}
}

// A closed endpoint and an id in use are Dial errors.
func TestDialRegistration(t *testing.T) {
	d := newDialHarness(t, testTimers)
	d.ep.Receive(fromAlice(1), offerMsg(0x100))
	in := d.incoming()
	d.ep.newID = func() (CallID, error) { return 0x100, nil }
	if _, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, false, nil); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("id in use: %v", err)
	}
	notEnded(t, in)
	d.ep.Close()
	if _, err := d.ep.Dial(context.Background(), Peer{ACI: aliceACI}, false, nil); !errors.Is(err, errEndpointClosed) {
		t.Fatalf("closed: %v", err)
	}
	if n := len(d.net.all()); n != 0 {
		t.Fatalf("sent %s", d.net.kinds())
	}
}

// SD62's glare, every case.
func TestDialGlare(t *testing.T) {
	t.Run("ours higher", func(t *testing.T) {
		d := newDialHarness(t, testTimers)
		c, _ := d.dial(0x900)
		d.ep.Receive(fromAlice(1), offerMsg(0x100))
		waitLog(t, d.logs, "signal offer ignored", `"why":"glare, ours wins"`)
		d.noIncoming()
		notEnded(t, c)
		c.Hangup("bye")
		waitDone(t, c)
	})
	t.Run("ours lower", func(t *testing.T) {
		d := newDialHarness(t, testTimers)
		c, _ := d.dial(0x100)
		d.ep.Receive(fromAlice(1), offerMsg(0x900))
		e := waitDone(t, c)
		if e.Kind != EndGlare {
			t.Fatalf("%+v", e)
		}
		checkSentRule(t, e)
		if h := d.hangupsSent(); !slices.Equal(h, []string{"normal 0"}) {
			t.Fatalf("hangups %q", h)
		}
		if in := d.incoming(); in.ID() != 0x900 {
			t.Fatal(in.ID())
		}
	})
	t.Run("equal ids", func(t *testing.T) {
		d := newDialHarness(t, testTimers)
		c, _ := d.dial(0x500)
		d.ep.Receive(fromAlice(1), offerMsg(0x500))
		e := waitDone(t, c)
		if e.Kind != EndGlare {
			t.Fatalf("%+v", e)
		}
		checkSentRule(t, e)
		d.noIncoming()
		waitLog(t, d.logs, "signal offer ignored", `"why":"glare, same id"`)
		if strings.Contains(d.logs.String(), "signal offer repeated") {
			t.Fatal("taken as a repeat")
		}
		if h := d.hangupsSent(); !slices.Equal(h, []string{"normal 0"}) {
			t.Fatalf("hangups %q (never Busy)", h)
		}
	})
	t.Run("ours ended, in its cleanup", func(t *testing.T) {
		d := newDialHarness(t, holdTimers())
		release := d.holdHangups()
		c, _ := d.dial(0x900)
		c.Hangup("cancelled")
		waitClosed(t, c.Ended(), "Ended") // its NORMAL is held: the call is still the endpoint's
		d.ep.Receive(fromAlice(1), offerMsg(0x100))
		if in := d.incoming(); in.ID() != 0x100 {
			t.Fatal(in.ID())
		}
		release()
		waitDone(t, c)
	})
	t.Run("before our offer is queued", func(t *testing.T) {
		d := newDialHarness(t, testTimers)
		cfg := d.ep.cfg
		c := newOutgoingCall(&cfg, 0x100, Peer{ACI: aliceACI}, false, d.ep.callEnded)
		reg := make(chan error, 1)
		d.ep.reqs <- func() { reg <- d.ep.register(c) } // as Dial does, before c.dial
		if err := <-reg; err != nil {
			t.Fatal(err)
		}
		d.ep.Receive(fromAlice(1), offerMsg(0x900))
		e := waitDone(t, c)
		if e.Kind != EndGlare || e.SentHangup {
			t.Fatalf("%+v", e)
		}
		if in := d.incoming(); in.ID() != 0x900 {
			t.Fatal(in.ID())
		}
		if n := len(d.net.all()); n != 0 {
			t.Fatalf("sent %s", d.net.kinds())
		}
	})
	t.Run("accepted between the check and glare", func(t *testing.T) {
		d := newDialHarness(t, testTimers)
		c, p := d.dial(0x100)
		d.answer(0x100, 1)
		waitHistory(t, p.fakeConn, "start dev1")
		block := make(chan struct{})
		c.exec(func() { <-block }) // the endpoint's check sees no accept yet
		p.emit(connEvent{kind: evICE, state: iceConnected})
		acceptOn(p, 0x100)
		d.ep.Receive(fromAlice(3), offerMsg(0x900)) // another device: glare is queued behind the accept
		if in := d.incoming(); in.ID() != 0x900 {
			t.Fatal(in.ID())
		}
		close(block)
		waitClosed(t, c.Accepted(), "Accepted")
		notEnded(t, c)
		waitLog(t, d.logs, "signal offer from another callee device: the call goes on")
		c.Hangup("bye")
		waitDone(t, c)
	})
}

// Answers and Busy reach only outgoing calls.
func TestDialAnswerBusyRouting(t *testing.T) {
	d := newDialHarness(t, testTimers)
	d.ep.Receive(fromAlice(1), offerMsg(0x77))
	in := d.incoming()
	d.ep.Receive(fromAlice(1), answerMsg(0x77, "x"))
	d.ep.Receive(fromAlice(1), Message{Kind: KindBusy, CallID: 0x77})
	d.ep.Receive(fromAlice(1), answerMsg(0x99, "x"))
	d.ep.Receive(fromAlice(1), Message{Kind: KindBusy, CallID: 0x99})
	waitLog(t, d.logs, "signal answer ignored: this call is incoming", `"call":"0x77"`)
	waitLog(t, d.logs, "signal busy ignored: this call is incoming", `"call":"0x77"`)
	waitLog(t, d.logs, "signal answer ignored: no outgoing call with this id", `"call":"0x99"`)
	waitLog(t, d.logs, "signal busy ignored: no outgoing call with this id", `"call":"0x99"`)
	notEnded(t, in)
	d.noConn()
	// Another account's answer for our outgoing call.
	c, p := d.dial(0x100)
	d.ep.Receive(Envelope{From: Peer{ACI: eveACI, Identity: ident(50)}, FromDevice: 1}, answerMsg(0x100, "eve"))
	waitLog(t, d.logs, "signal message from another account for a call ignored", `"kind":"answer"`)
	sync1(t, c)
	if len(p.history()) != 0 {
		t.Fatalf("%q", p.history())
	}
	c.Hangup("bye")
	waitDone(t, c)
}

// ICE failure before the accept leaves that device out; the last one's ends the call.
func TestDialICEFailure(t *testing.T) {
	d := newDialHarness(t, testTimers)
	c, p := d.dial(0x100)
	d.answer(0x100, 1)
	d.answer(0x100, 3)
	c3 := d.conn()
	waitHistory(t, c3.fakeConn, "start dev3")
	c3.emit(connEvent{kind: evICE, state: iceFailed})
	waitClosed(t, c3.closed, "device 3 closed")
	notEnded(t, c)
	d.ep.Receive(fromAlice(3), iceMsg(0x100, hostLine)) // left out
	d.answer(0x100, 3)
	d.noConn()
	p.emit(connEvent{kind: evICE, state: iceFailed})
	e := waitDone(t, c)
	if e.Kind != EndICEFailed || e.Reason != "" {
		t.Fatalf("%+v", e)
	}
	checkSentRule(t, e)
	if h := d.hangupsSent(); !slices.Equal(h, []string{"normal 0"}) {
		t.Fatalf("hangups %q", h)
	}
}

// SD60's device failures: an unparsable answer, a child that fails to build or start.
// One of two devices: a Warn, the call goes on. The first answering device, which the
// only device is: EndICEFailed, NORMAL, whatever other devices might answer later.
func TestDialDeviceFailures(t *testing.T) {
	bad := func(d *dialHarness) {
		d.ep.Receive(fromAlice(3), Message{Kind: KindAnswer, CallID: 0x100, Opaque: []byte{0xff}})
	}
	failStart := func(d *dialHarness) {
		d.mu.Lock()
		d.startErr["dev3"] = errors.New("no ufrag")
		d.mu.Unlock()
		d.answer(0x100, 3)
	}
	failBuild := func(d *dialHarness) {
		d.mu.Lock()
		d.connErr = errors.New("no socket")
		d.mu.Unlock()
		d.answer(0x100, 3)
	}
	for _, r := range []struct {
		name string
		act  func(d *dialHarness)
		warn string
	}{
		{"unparsable answer", bad, "signal answer unparsable"},
		{"child start fails", failStart, "signal connection not started"},
		{"child build fails", failBuild, "signal connection not built"},
	} {
		t.Run("one of two/"+r.name, func(t *testing.T) {
			d := newDialHarness(t, testTimers)
			c, p := d.dial(0x100)
			d.answer(0x100, 1)
			waitHistory(t, p.fakeConn, "start dev1")
			r.act(d)
			waitLog(t, d.logs, `"level":"warn"`, r.warn, `"from_device":3`)
			notEnded(t, c)
			// Its later answers and ICE are ignored.
			d.mu.Lock()
			d.connErr = nil
			d.mu.Unlock()
			for len(d.conns) > 0 {
				<-d.conns
			}
			d.answer(0x100, 3)
			d.ep.Receive(fromAlice(3), iceMsg(0x100, hostLine))
			d.noConn()
			p.emit(connEvent{kind: evICE, state: iceConnected})
			acceptOn(p, 0x100)
			waitClosed(t, c.Accepted(), "Accepted")
			c.Hangup("bye")
			waitDone(t, c)
		})
	}
	for _, r := range []struct {
		name string
		act  func(d *dialHarness)
	}{
		{"unparsable answer", func(d *dialHarness) {
			d.ep.Receive(fromAlice(1), Message{Kind: KindAnswer, CallID: 0x100, Opaque: []byte{0xff}})
		}},
		{"start fails", func(d *dialHarness) {
			d.mu.Lock()
			d.startErr["dev1"] = errors.New("no ufrag")
			d.mu.Unlock()
			d.answer(0x100, 1)
		}},
	} {
		t.Run("the only device/"+r.name, func(t *testing.T) {
			d := newDialHarness(t, testTimers)
			c, p := d.dial(0x100)
			r.act(d)
			e := waitDone(t, c)
			if e.Kind != EndICEFailed || !strings.HasPrefix(e.Reason, "device 1: ") {
				t.Fatalf("%+v", e)
			}
			checkSentRule(t, e)
			if h := d.hangupsSent(); !slices.Equal(h, []string{"normal 0"}) {
				t.Fatalf("hangups %q", h)
			}
			waitClosed(t, p.closed, "parent closed")
		})
	}
}

// A loser whose close blocks until its events are taken: no deadlock, no leak.
func TestDialLoserCloseBlocks(t *testing.T) {
	d := newDialHarness(t, testTimers)
	before := runtime.NumGoroutine()
	c, p, c3, c4 := d.forked(0x100)
	p.blockClose.Store(true)
	c4.blockClose.Store(true)
	acceptOn(c3, 0x100)
	waitClosed(t, c.Accepted(), "Accepted")
	waitClosed(t, p.closed, "parent closed")
	waitClosed(t, c4.closed, "device 4 closed")
	c.Hangup("bye")
	waitDone(t, c)
	checkGoroutines(t, before)
}

// The fake network delivers each message to every device of the ACI, as Signal's server
// does: devices 1 and 4 drop device 3's targeted candidates, 3 takes them.
func TestDialTargetedReachEveryDevice(t *testing.T) {
	d := newDialHarness(t, testTimers)
	bob := Peer{ACI: bobACI, Identity: ident(100)}
	callees := map[DeviceID]*harness{}
	logs := map[DeviceID]*syncBuf{}
	for _, dev := range []DeviceID{1, 3, 4} {
		logs[dev] = &syncBuf{}
		log := zerolog.New(io.MultiWriter(zerolog.NewTestWriter(t), logs[dev])).Level(zerolog.DebugLevel).With().Uint32("callee", uint32(dev)).Logger()
		callees[dev] = newHarnessCfg(t, testTimers, log, func(cfg *Config) {
			cfg.Device, cfg.Identity = dev, alice.Identity
			cfg.Send = func(ctx context.Context, to Peer, m Message) error {
				d.ep.Receive(fromAlice(dev), m)
				return nil
			}
		})
	}
	d.mu.Lock()
	d.deliver = func(m Message) {
		for _, h := range callees {
			h.ep.Receive(Envelope{From: bob, FromDevice: ourDev}, m)
		}
	}
	d.mu.Unlock()
	c, p := d.dial(0x100)
	in := map[DeviceID]*Call{}
	for dev, h := range callees {
		in[dev] = h.incoming()
	}
	if err := in[1].Proceed(); err != nil {
		t.Fatal(err)
	}
	waitHistory(t, p.fakeConn, "start ufrg")
	if err := in[3].Proceed(); err != nil {
		t.Fatal(err)
	}
	c3 := d.conn()
	waitHistory(t, c3.fakeConn, "start ufrg")
	cand(c3, hostLine)
	f3 := callees[3].conn()
	waitHistory(t, f3, "add host")
	for _, dev := range []DeviceID{1, 4} {
		waitLog(t, logs[dev], "signal message for another device ignored", `"kind":"ice"`, `"dest":3`)
	}
	// The parent's broadcast candidate reaches every device that proceeded.
	f1 := callees[1].conn()
	cand(p, relayLine)
	waitHistory(t, f1, "add relay")
	waitHistory(t, f3, "add relay")
	c.Hangup("bye")
	waitDone(t, c)
	for dev, ic := range in {
		if e := waitDone(t, ic); e.Kind != EndRemote {
			t.Fatalf("device %d: %+v", dev, e)
		}
	}
}
