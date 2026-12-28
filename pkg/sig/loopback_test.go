package sig

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/ice/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The in-process call (sg-plan §7.1): a test-only caller built from the same pieces (a
// caller-role pionConn: controlling agent, its own X25519 key, keys derived as caller,
// SSRC 1002) against a real Endpoint, over localhost ICE with SRTP, RTP data and Opus.
// The caller is device 1 of alice's account, we are device 2 of ours.

var loopbackTimers = timers{
	offerMaxAge:     60 * time.Second,
	ring:            20 * time.Second,
	dataResend:      200 * time.Millisecond,
	iceDisconnected: time.Second,
	iceFailed:       time.Second,
	icePairs:        5 * time.Second,
	pending:         5 * time.Second,
	send:            2 * time.Second,
	rtcpInterval:    200 * time.Millisecond,
	videoReports:    100 * time.Millisecond,
	videoFeedback:   50 * time.Millisecond,
}

// loopbackICE restricts an agent to 127.0.0.1 over UDP, without mDNS.
var loopbackICE = []ice.AgentOption{
	ice.WithIncludeLoopback(),
	ice.WithIPFilter(func(ip net.IP) bool { return ip.IsLoopback() && ip.To4() != nil }),
	ice.WithNetworkTypes([]ice.NetworkType{ice.NetworkTypeUDP4}),
	ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
}

// tone is a looping 0.5 sine at hz.
func tone(hz float64) media.Source {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = float32(0.5 * math.Sin(2*math.Pi*hz*float64(i)/media.SampleRate))
	}
	return media.NewClip(s, true)
}

// loudMeter counts the samples of 20 ms frames whose peak is above -20 dBFS.
type loudMeter struct{ loud atomic.Int64 }

func (m *loudMeter) WritePCM(src []float32) {
	var peak float32
	for _, v := range src {
		peak = max(peak, float32(math.Abs(float64(v))))
	}
	if peak > 0.1 {
		m.loud.Add(int64(len(src)))
	}
}

func (m *loudMeter) seconds() float64 { return media.Duration(int(m.loud.Load())).Seconds() }

// meter pulls src every 20 ms until ctx ends.
func meter(ctx context.Context, wg *sync.WaitGroup, src media.Source) *loudMeter {
	m := &loudMeter{}
	wg.Go(func() { media.Pump(ctx, media.RealClock{}, media.FrameSamples, src, m) })
	return m
}

type loopOpts struct {
	callerICE      []ice.AgentOption
	callerSwapIDs  bool          // the caller derives with the identity keys swapped
	relayOnly      bool          // our side
	relays         []ICEServer   // our side's
	log            io.Writer     // our side's log, instead of the test's
	callerDelay    time.Duration // the caller's checks start this long after our answer
	rtcp           RTCPMode
	iceBeforeOffer bool
	mediaAtConnect bool // the caller sends audio from the connect, not from our accept
	timers         *timers
	video          *videoHooks // the caller's; set = both sides have video
}

// loop is one in-process call.
type loop struct {
	t        *testing.T
	ep       *Endpoint
	caller   *pionConn
	calleeID IdentityKey // the identity the caller derives with as the callee's
	callerRx *media.Ring
	callID   CallID

	mu        sync.Mutex
	toCaller  []Message // our signalling, in order
	callerIn  chan Message
	callerEv  chan connEvent
	stop      chan struct{}
	loopDone  chan struct{}
	connected chan struct{} // the caller's ICE
	gotAccept chan struct{} // the caller saw our accepted
	dataIn    []dataMessage // RTP data the caller received
	call      chan *Call
}

func newLoop(t *testing.T, o loopOpts) *loop {
	t.Helper()
	tm := loopbackTimers
	if o.timers != nil {
		tm = *o.timers
	}
	l := &loop{t: t, callID: 0x5f1e0123456789ab, callerIn: make(chan Message, 64), callerEv: make(chan connEvent, 64),
		stop: make(chan struct{}), loopDone: make(chan struct{}), connected: make(chan struct{}),
		gotAccept: make(chan struct{}), call: make(chan *Call, 1),
		callerRx: media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax))}
	log := zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)
	ours := log
	if o.log != nil {
		ours = zerolog.New(o.log)
	}
	ep, err := NewEndpoint(Config{
		Device: ourDev, Identity: ident(100), RelayOnly: o.relayOnly, ICEServers: o.relays, RTCP: o.rtcp, Video: o.video != nil, Log: ours.With().Str("side", "callee").Logger(),
		Send: func(ctx context.Context, to Peer, m Message) error {
			l.mu.Lock()
			l.toCaller = append(l.toCaller, m)
			l.mu.Unlock()
			select {
			case l.callerIn <- m:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		},
		timers: tm, iceOpts: loopbackICE,
	})
	if err != nil {
		t.Fatal(err)
	}
	ep.OnIncoming(func(c *Call) { l.call <- c })
	l.ep = ep

	caller, callee := alice.Identity, ident(100)
	if o.callerSwapIDs {
		caller, callee = callee, caller
	}
	l.calleeID = callee
	conn, err := newPionConn(connConfig{
		role: roleCaller, callID: l.callID, device: ourDev, identity: caller,
		rtcp: o.rtcp, timers: tm, clock: media.RealClock{}, log: log.With().Str("side", "caller").Logger(),
		audioOut: l.callerRx, play: tone(440), video: o.video,
		events: func(ev connEvent) {
			select {
			case l.callerEv <- ev:
			case <-l.stop:
			}
		},
		iceOpts: append(append([]ice.AgentOption(nil), loopbackICE...), o.callerICE...),
	})
	if err != nil {
		t.Fatal(err)
	}
	l.caller = conn.(*pionConn)

	offer := Message{Kind: KindOffer, CallID: l.callID, Opaque: encodeOfferAnswer(l.caller.local())}
	if !o.iceBeforeOffer {
		ep.Receive(fromAlice(1), offer)
	}
	go l.run(o)
	if o.iceBeforeOffer {
		time.Sleep(300 * time.Millisecond) // the caller's candidates go first
		ep.Receive(fromAlice(1), offer)
	}
	t.Cleanup(l.close)
	return l
}

// run is the test caller's goroutine: our signalling in, its connection's events out.
func (l *loop) run(o loopOpts) {
	defer close(l.loopDone)
	started := false
	var late <-chan time.Time // the caller's start, with the answer
	var answer ConnParams
	for {
		select {
		case <-l.stop:
			return
		case <-late:
			if err := l.caller.start(answer, l.calleeID); err != nil {
				l.t.Errorf("caller start: %v", err)
			}
		case m := <-l.callerIn:
			switch m.Kind {
			case KindAnswer:
				p, err := ParseAnswer(m.Opaque)
				if err != nil {
					l.t.Errorf("answer: %v", err)
					continue
				}
				started = true
				late, answer = time.After(o.callerDelay), p
			case KindICE:
				for _, b := range m.ICE {
					c, err := ParseICE(b)
					if err != nil || c.Line == "" {
						continue
					}
					if !started {
						l.t.Errorf("ICE before the answer")
					}
					if err := l.caller.addRemote(c); err != nil {
						l.t.Errorf("caller addRemote: %v", err)
					}
				}
			}
		case ev := <-l.callerEv:
			switch ev.kind {
			case evCandidate:
				l.ep.Receive(fromAlice(1), Message{Kind: KindICE, CallID: l.callID, ICE: [][]byte{ev.opaque}, Destination: ourDev})
			case evICE:
				if ev.state == iceConnected {
					select {
					case <-l.connected:
					default:
						close(l.connected)
						if o.mediaAtConnect {
							l.caller.startMedia()
						}
					}
				}
			case evData:
				l.mu.Lock()
				l.dataIn = append(l.dataIn, ev.data)
				l.mu.Unlock()
				if a := ev.data.accepted; a != nil && a.id != nil && CallID(*a.id) == l.callID {
					select {
					case <-l.gotAccept:
					default:
						l.caller.startMedia()
						close(l.gotAccept)
					}
				}
			}
		}
	}
}

func (l *loop) close() {
	select {
	case <-l.stop:
		return
	default:
	}
	close(l.stop)
	<-l.loopDone
	l.caller.close()
	l.ep.Close()
}

func (l *loop) incoming() *Call {
	l.t.Helper()
	select {
	case c := <-l.call:
		return c
	case <-time.After(5 * time.Second):
		l.t.Fatal("no incoming call")
		return nil
	}
}

func (l *loop) sent() []Message {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Message(nil), l.toCaller...)
}

func (l *loop) received() []dataMessage {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]dataMessage(nil), l.dataIn...)
}

func within(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("%s: not within %v", what, d)
	}
}

// checkGoroutines waits for the goroutine count to fall back to before.
func checkGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before {
		buf := make([]byte, 1<<16)
		t.Fatalf("%d goroutines left over (%d before):\n%s", n-before, before, buf[:runtime.Stack(buf, true)])
	}
}

// A full call: accept before the connect, audio both ways, the caller's hangup by RTP
// data. With renom, the caller nominates libwebrtc's way (0xC001, increasing values).
func testFullCall(t *testing.T, o loopOpts) (*loop, *Call) {
	l := newLoop(t, o)
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	if err := c.Accept(); err != nil { // before ICE: queued
		t.Fatal(err)
	}
	c.Play(tone(660))
	within(t, c.Connected(), 5*time.Second, "callee connected")
	within(t, l.gotAccept, time.Second, "caller got Accepted within 1 s of the connect")
	within(t, c.Accepted(), time.Second, "Accepted")

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	calleeIn, callerIn := meter(ctx, &wg, c.AudioOut()), meter(ctx, &wg, l.callerRx)
	time.Sleep(1700 * time.Millisecond)
	cancel()
	wg.Wait()
	if calleeIn.seconds() < 1.2 || callerIn.seconds() < 1.2 {
		t.Fatalf("loud audio: callee got %.2f s, caller %.2f s (need ≥ 1.2 s each)", calleeIn.seconds(), callerIn.seconds())
	}
	within(t, c.Ready(), time.Second, "Ready")
	return l, c
}

func endByCaller(t *testing.T, l *loop, c *Call) {
	t.Helper()
	at := time.Now()
	l.caller.hangup(HangupNormal, 0)
	e := waitDone(t, c)
	if e.Kind != EndRemote || e.Via != "rtp data" || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if d := time.Since(at); d > 200*time.Millisecond {
		t.Fatalf("ended %v after the hangup (need ≤ 200 ms)", d)
	}
}

func TestLoopbackCall(t *testing.T) {
	before := runtime.NumGoroutine()
	l, c := testFullCall(t, loopOpts{})
	s := c.Stats()
	if s.SRTPFail != 0 || s.TxPackets < 20 || s.In[Stream{SSRC: callerAudioSSRC, PT: opusPT}] < 20 ||
		s.DataIn != 0 || s.DataOut < 1 || s.OpusMin == 0 || s.EarlyAudio != 0 {
		t.Fatalf("callee stats %+v", s)
	}
	cs := l.caller.stats()
	if cs.SRTPFail != 0 || cs.In[Stream{SSRC: calleeAudioSSRC, PT: opusPT}] < 20 || cs.DataIn < 1 {
		t.Fatalf("caller stats %+v", cs)
	}
	in := c.Info()
	if in.Local != "host udp4" || in.Remote == "" || in.KeyDiagnosis != "" {
		t.Fatalf("%+v", in)
	}
	// The accept is {accepted, senderStatus, seqnum}, re-sent with the same seqnum.
	got := l.received()
	if len(got) < 2 {
		t.Fatalf("%d RTP data messages", len(got))
	}
	m := got[0]
	if m.accepted == nil || *m.accepted.id != uint64(l.callID) || m.senderStatus == nil || !*m.senderStatus.audio ||
		*m.senderStatus.video || m.seqnum == nil || *m.seqnum != 1 || *got[1].seqnum != 1 {
		t.Fatalf("%+v", m)
	}
	// Signalling: the answer, ICE targeted at the caller's device; nothing else.
	for i, sm := range l.sent() {
		if (i == 0) != (sm.Kind == KindAnswer) || sm.Destination != 1 || sm.Kind == KindHangup {
			t.Fatalf("sent %d: %s to %d", i, sm.Kind, sm.Destination)
		}
	}
	endByCaller(t, l, c)
	l.close()
	checkGoroutines(t, before)
}

func TestLoopbackRenomination(t *testing.T) {
	var n atomic.Uint32
	gen := func() uint32 { return n.Add(1) }
	l, c := testFullCall(t, loopOpts{callerICE: []ice.AgentOption{
		ice.WithRenomination(gen), ice.WithNominationAttribute(0xC001)}})
	// Two renominations mid-call with increasing 0xC001 values (pion's first
	// nomination is USE-CANDIDATE alone); audio goes on. pion's RenominateCandidate
	// does not run on its agent's loop and races with it (ice/agent.go:2060-2110), so
	// this caller-side step runs only without -race; our callee never calls it.
	if raceEnabled {
		endByCaller(t, l, c)
		return
	}
	pair, err := l.caller.agent.GetSelectedCandidatePair()
	if err != nil || pair == nil {
		t.Fatalf("no selected pair: %v", err)
	}
	for range 2 {
		if err := l.caller.agent.RenominateCandidate(pair.Local, pair.Remote); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.Stats()
	time.Sleep(700 * time.Millisecond)
	if s := c.Stats(); s.Stream.Packets < 5 {
		t.Fatalf("audio stopped after the renomination: %+v", s.Stream)
	}
	if n.Load() != 2 {
		t.Fatalf("nomination values used: %d", n.Load())
	}
	endByCaller(t, l, c)
}

// The accept 300 ms after the connect: no audio either way before it.
func TestLoopbackLateAccept(t *testing.T) {
	l := newLoop(t, loopOpts{})
	c := l.incoming()
	c.Play(tone(660))
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "connected")
	time.Sleep(300 * time.Millisecond)
	select {
	case <-l.gotAccept:
		t.Fatal("accepted before Accept")
	default:
	}
	if s, cs := c.Stats(), l.caller.stats(); s.TxPackets != 0 || cs.TxPackets != 0 || s.EarlyAudio != 0 {
		t.Fatalf("audio before the accept: callee %+v, caller %+v", s, cs)
	}
	if err := c.Accept(); err != nil {
		t.Fatal(err)
	}
	within(t, l.gotAccept, time.Second, "Accepted")
	time.Sleep(500 * time.Millisecond)
	if s := c.Stats(); s.TxPackets == 0 || s.Stream.Packets == 0 {
		t.Fatalf("%+v", s)
	}
	endByCaller(t, l, c)
}

// Hangup before the accept: NORMAL by signalling (broadcast) and by RTP data.
func TestLoopbackDecline(t *testing.T) {
	l := newLoop(t, loopOpts{})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, l.connected, 5*time.Second, "caller connected")
	within(t, c.Connected(), 5*time.Second, "callee connected")
	c.Hangup("declined")
	e := waitDone(t, c)
	if e.Kind != EndLocal || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	sent := l.sent()
	if last := sent[len(sent)-1]; last.Kind != KindHangup || last.Hangup != HangupNormal || last.Destination != 0 {
		t.Fatalf("%+v", last)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for _, m := range l.received() {
			if m.hangup != nil && *m.hangup.typ == int32(HangupNormal) && *m.hangup.id == uint64(l.callID) && m.accepted == nil {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no RTP data hangup: %+v", l.received())
}

// Drop before the accept: after the answer and ICE, the caller sees nothing from us.
func TestLoopbackDrop(t *testing.T) {
	l := newLoop(t, loopOpts{})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "connected")
	c.Drop("error")
	if e := waitDone(t, c); e.Kind != EndDropped || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	time.Sleep(300 * time.Millisecond)
	for _, m := range l.sent() {
		if m.Kind != KindAnswer && m.Kind != KindICE {
			t.Fatalf("sent a %s", m.Kind)
		}
	}
	if d := l.received(); len(d) != 0 {
		t.Fatalf("RTP data sent: %+v", d)
	}
}

// The caller's Hangup{ACCEPTED, 1}: our primary took the call.
func TestLoopbackAcceptedElsewhere(t *testing.T) {
	before := runtime.NumGoroutine()
	l := newLoop(t, loopOpts{})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "connected")
	n := len(l.sent())
	l.ep.Receive(fromAlice(1), hangupMsg(l.callID, HangupAccepted, 1))
	if e := waitDone(t, c); e.Kind != EndAcceptedElsewhere || e.Device != 1 || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	time.Sleep(200 * time.Millisecond)
	if len(l.sent()) != n || len(l.received()) != 0 {
		t.Fatalf("sent after the end: %d signalling, %d RTP data", len(l.sent())-n, len(l.received()))
	}
	l.close()
	checkGoroutines(t, before)
}

// The caller's Hangup{ACCEPTED, 2} (our own accept, echoed): ignored.
func TestLoopbackOwnAcceptEchoed(t *testing.T) {
	l, c := testFullCall(t, loopOpts{})
	l.ep.Receive(fromAlice(1), hangupMsg(l.callID, HangupAccepted, ourDev))
	select {
	case <-c.Done():
		t.Fatalf("ended: %+v", c.End())
	case <-time.After(300 * time.Millisecond):
	}
	endByCaller(t, l, c)
}

// The caller derives with the identity keys swapped: every packet fails, SD13 says why.
func TestLoopbackKeyDiagnosis(t *testing.T) {
	l := newLoop(t, loopOpts{callerSwapIDs: true, mediaAtConnect: true})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "connected")
	deadline := time.Now().Add(6 * time.Second)
	for c.Info().KeyDiagnosis == "" && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if d := c.Info().KeyDiagnosis; d != diagIdentitiesSwapped {
		t.Fatalf("diagnosis %q", d)
	}
	if s := c.Stats(); s.SRTPFail < diagnosisPackets {
		t.Fatalf("%+v", s)
	}
	c.Drop("test over")
	waitDone(t, c)
}

// ICE before the offer: kept, replayed, connected.
func TestLoopbackICEBeforeOffer(t *testing.T) {
	l, c := testFullCall(t, loopOpts{iceBeforeOffer: true})
	endByCaller(t, l, c)
}

// RelayOnly without servers: no candidates, ICE fails, nothing sent but the answer.
func TestLoopbackRelayOnlyFails(t *testing.T) {
	tm := loopbackTimers
	tm.iceDisconnected, tm.iceFailed = 300*time.Millisecond, 300*time.Millisecond
	l := newLoop(t, loopOpts{relayOnly: true, timers: &tm})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	e := waitDone(t, c)
	if e.Kind != EndICEFailed || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if s := l.sent(); len(s) != 1 || s[0].Kind != KindAnswer {
		t.Fatalf("sent %d messages", len(s))
	}
}

// Receiver reports reach the caller with the right SSRCs; without video nothing else does.
func TestLoopbackReceiverReports(t *testing.T) {
	l, c := testFullCall(t, loopOpts{rtcp: RTCPReceiverReports})
	cs := l.caller.stats()
	if cs.RTCPIn[201] < 3 || len(cs.RTCPIn) != 1 || cs.SRTCPFail != 0 {
		t.Fatalf("caller RTCP in %v, %d failed", cs.RTCPIn, cs.SRTCPFail)
	}
	if s := c.Stats(); s.RTCPOut < 3 {
		t.Fatalf("callee RTCP out %d", s.RTCPOut)
	}
	endByCaller(t, l, c)
}

// With video both sides send sender reports of their audio and, from its first frame on,
// their video, every videoReports whatever the RTCP mode, and take the other's.
func TestLoopbackSenderReports(t *testing.T) {
	tm := loopbackTimers
	tm.rtcpInterval = time.Hour
	l, c := acceptedLoop(t, loopOpts{video: &videoHooks{}, timers: &tm})
	ours := c.statConn.(*pionConn)
	has := func(r *rrState) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.lsr != 0
	}
	waitFor(t, "the audio's reports", func() bool { return has(&l.caller.rr) && has(&ours.rr) })
	if has(&l.caller.video.rr) || has(&ours.video.rr) {
		t.Error("a report of a video that never was")
	}
	f := media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 2), RTPTime: 1}
	if err := errors.Join(l.caller.sendVideo(f), c.SendVideo(f)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the video's reports", func() bool { return has(&l.caller.video.rr) && has(&ours.video.rr) })
}

// dialLoop is an outgoing call over real pion and loopback ICE (SD70): our real
// Endpoint (bob's device 2) dials alice, whose devices are real Endpoints sharing one
// identity. Every message reaches every device of the receiving account, as Signal's
// server delivers it, with the Destination unchanged; each Endpoint filters.
type dialLoop struct {
	t       *testing.T
	caller  *Endpoint
	callees map[DeviceID]*Endpoint
	calls   map[DeviceID]chan *Call
	logs    map[DeviceID]*syncBuf
}

func newDialLoop(t *testing.T, devices ...DeviceID) *dialLoop {
	t.Helper()
	n := &dialLoop{t: t, callees: map[DeviceID]*Endpoint{}, calls: map[DeviceID]chan *Call{}, logs: map[DeviceID]*syncBuf{}}
	bob := Peer{ACI: bobACI, Identity: ident(100)}
	log := zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)
	var err error
	n.caller, err = NewEndpoint(Config{
		Device: ourDev, Identity: bob.Identity, Log: log.With().Str("side", "caller").Logger(),
		Send: func(ctx context.Context, to Peer, m Message) error {
			for _, ep := range n.callees {
				ep.Receive(Envelope{From: bob, FromDevice: ourDev}, m)
			}
			return nil
		},
		timers: loopbackTimers, iceOpts: loopbackICE,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, dev := range devices {
		n.logs[dev] = &syncBuf{}
		n.calls[dev] = make(chan *Call, 1)
		ep, err := NewEndpoint(Config{
			Device: dev, Identity: alice.Identity,
			Log: zerolog.New(io.MultiWriter(zerolog.NewTestWriter(t), n.logs[dev])).Level(zerolog.DebugLevel).
				With().Uint32("callee", uint32(dev)).Logger(),
			Send: func(ctx context.Context, to Peer, m Message) error {
				n.caller.Receive(Envelope{From: alice, FromDevice: dev}, m)
				return nil
			},
			timers: loopbackTimers, iceOpts: loopbackICE,
		})
		if err != nil {
			t.Fatal(err)
		}
		ep.OnIncoming(func(c *Call) { n.calls[dev] <- c })
		n.callees[dev] = ep
	}
	t.Cleanup(n.close)
	return n
}

func (n *dialLoop) close() {
	n.caller.Close()
	for _, ep := range n.callees {
		ep.Close()
	}
}

func (n *dialLoop) dial() *Call {
	n.t.Helper()
	c, err := n.caller.Dial(context.Background(), Peer{ACI: aliceACI}, false, nil)
	if err != nil {
		n.t.Fatal(err)
	}
	return c
}

// incoming is device dev's ringing call.
func (n *dialLoop) incoming(dev DeviceID) *Call {
	n.t.Helper()
	select {
	case c := <-n.calls[dev]:
		return c
	case <-time.After(5 * time.Second):
		n.t.Fatalf("device %d: no incoming call", dev)
		return nil
	}
}

// proceedFirst has dev proceed and waits for our side to have taken its answer, so the
// next device to answer gets a child.
func proceedFirst(t *testing.T, out, in *Call) {
	t.Helper()
	if err := in.Proceed(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for out.Info().Proceeded.IsZero() {
		if time.Now().After(deadline) {
			t.Fatal("our side took no answer")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Forking: 1 and 3 proceed, 3 accepts; audio both ways with 3; 1 and the never
// proceeding 2 end accepted elsewhere; 1 and 2 drop 3's targeted candidates.
func TestLoopbackDialForking(t *testing.T) {
	before := runtime.NumGoroutine()
	n := newDialLoop(t, 1, 2, 3)
	c := n.dial()
	c.Play(tone(440))
	in1, in2, in3 := n.incoming(1), n.incoming(2), n.incoming(3)
	proceedFirst(t, c, in1)
	in3.Play(tone(660))
	if err := in3.Proceed(); err != nil {
		t.Fatal(err)
	}
	if err := in3.Accept(); err != nil { // held until 3's ICE connects
		t.Fatal(err)
	}
	within(t, c.Accepted(), 8*time.Second, "Accepted")
	if c.PeerDevice() != 3 {
		t.Fatalf("accepted by %d", c.PeerDevice())
	}
	within(t, c.Connected(), time.Second, "Connected")

	for _, r := range []struct {
		in  *Call
		via string // "" = either
	}{{in1, ""}, {in2, "signalling"}} {
		e := waitDone(t, r.in)
		if e.Kind != EndAcceptedElsewhere || e.Device != 3 || e.SentHangup || r.via != "" && e.Via != r.via {
			t.Fatalf("%+v", e)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	callerIn, calleeIn := meter(ctx, &wg, c.AudioOut()), meter(ctx, &wg, in3.AudioOut())
	time.Sleep(1700 * time.Millisecond)
	cancel()
	wg.Wait()
	if callerIn.seconds() < 1.2 || calleeIn.seconds() < 1.2 {
		t.Fatalf("loud audio: caller got %.2f s, callee %.2f s (need ≥ 1.2 s each)", callerIn.seconds(), calleeIn.seconds())
	}
	within(t, c.Ready(), time.Second, "Ready")
	s, s3 := c.Stats(), in3.Stats()
	if s.SRTPFail != 0 || s.DataIn < 1 || s.TxPackets < 20 || s.In[Stream{SSRC: calleeAudioSSRC, PT: opusPT}] < 20 {
		t.Fatalf("caller stats %+v", s)
	}
	if s3.SRTPFail != 0 || s3.In[Stream{SSRC: callerAudioSSRC, PT: opusPT}] < 20 || s3.DataErrors != 0 {
		t.Fatalf("callee stats %+v", s3)
	}
	if in := c.Info(); in.Local != "host udp4" || in.KeyDiagnosis != "" || in.Accepted.Before(in.Proceeded) {
		t.Fatalf("%+v", in)
	}
	for _, dev := range []DeviceID{1, 2} {
		waitLog(t, n.logs[dev], "signal message for another device ignored", `"kind":"ice"`, `"dest":3`)
	}
	c.Hangup("bye")
	if e := waitDone(t, c); e.Kind != EndLocal || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if e := waitDone(t, in3); e.Kind != EndRemote {
		t.Fatalf("%+v", e)
	}
	n.close()
	checkGoroutines(t, before)
}

// 1 declines: 2 and 3 end declined elsewhere (1).
func TestLoopbackDialDecline(t *testing.T) {
	n := newDialLoop(t, 1, 2, 3)
	c := n.dial()
	in1, in2, in3 := n.incoming(1), n.incoming(2), n.incoming(3)
	proceedFirst(t, c, in1)
	if err := in3.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "Connected")
	in1.Hangup("declined")
	e := waitDone(t, c)
	if e.Kind != EndDeclined || e.Device != 1 || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	for _, in := range []*Call{in2, in3} {
		if e := waitDone(t, in); e.Kind != EndDeclinedElsewhere || e.Device != 1 || e.SentHangup {
			t.Fatalf("%+v", e)
		}
	}
	if e := waitDone(t, in1); e.Kind != EndLocal {
		t.Fatalf("%+v", e)
	}
}

// Our Hangup before the accept: every device ends remote hangup.
func TestLoopbackDialCancel(t *testing.T) {
	n := newDialLoop(t, 1, 2, 3)
	c := n.dial()
	in1, in2, in3 := n.incoming(1), n.incoming(2), n.incoming(3)
	proceedFirst(t, c, in1)
	if err := in3.Proceed(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 5*time.Second, "Connected")
	c.Hangup("cancelled")
	if e := waitDone(t, c); e.Kind != EndLocal || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	for _, in := range []*Call{in1, in2, in3} {
		if e := waitDone(t, in); e.Kind != EndRemote || e.SentHangup {
			t.Fatalf("%+v", e)
		}
	}
}
