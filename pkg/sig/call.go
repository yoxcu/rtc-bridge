package sig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The errors of the Call methods.
var (
	ErrEnded        = errors.New("sig: the call has ended")
	ErrNotProceeded = errors.New("sig: the call has not proceeded")
	ErrProceeded    = errors.New("sig: the call has already proceeded")
)

// errNotIncoming is Proceed's and Accept's error on an outgoing call (SD57).
var errNotIncoming = errors.New("sig: not an incoming call")

// callState is the callee's state machine (sg-plan §3.2). A caller uses three of them:
// stOffered from Dial on (the offer queued, ringing), stAccepted once a device won
// (SD59), stEnded.
type callState uint8

const (
	stOffered    callState = iota + 1 // reported, nothing sent; a caller's: ringing
	stConnecting                      // answered, ICE running
	stConnected                       // ICE connected, not accepted
	stAccepted                        // our accept went out (a caller's: the peer's came): media flows
	stEnded
)

// Call is one 1:1 call. One goroutine owns its state (RingRTC's actor model): the API,
// the endpoint's messages, the connection's events and the timers all reach it as
// functions run there, so the state needs no lock; what other goroutines read is under
// mu. Ended closes once the end is decided. Done closes once, after the connections are
// closed and the last signalling message went out: an ended call leaves no goroutine
// and no socket.
type Call struct {
	id       CallID
	peer     Peer
	video    bool
	outgoing bool // Dial's: the caller's state machine (dial.go); fixed at construction
	cfg      *Config
	newConn  connFactory
	log      zerolog.Logger

	in      chan func()
	stopped chan struct{} // the end is decided: the goroutine takes no more input (Ended)
	done    chan struct{}

	connected, accepted, ready chan struct{}
	rx                         *media.Ring
	play                       media.Switch
	videoIO                    videoHooks
	sig                        *signaller
	ringTimer                  *time.Timer
	onEnd                      func(*Call)

	// Owned by the goroutine.
	state        callState
	legs         []*leg       // the current connections: their events count, finish and cleanup reach them
	conn         connection   // the active one: the callee's only one
	local        *localParams // a caller's key and credentials, shared by its legs; nil for a callee
	acceptQueued bool
	queuedICE    []Candidate // remote candidates before Proceed
	badLogged    bool
	senderSeq    *uint64 // the last seqnum of each RTP data status taken
	receiverSeq  *uint64
	peerStatus   string
	recvStatus   uint64

	// A caller's, owned by the goroutine (SD58-SD60).
	parent      *leg                     // the first connection: unbound (device 0) until the first answer
	active      *leg                     // the winner, from the accept on
	infoLeg     *leg                     // whose pair and key diagnosis Info shows
	devices     map[DeviceID]bool        // the devices that answered; one without a leg in legs is left out
	pendICE     map[DeviceID][]Candidate // candidates of devices that have not answered yet
	offerQueued bool
	closing     sync.WaitGroup // losers closed off the goroutine; cleanup waits for them

	mu sync.Mutex // guards what other goroutines read
	// peerDevice and remote are written only on the goroutine, under mu (a caller learns
	// them at the accept, SD57); the goroutine reads them without it.
	peerDevice DeviceID
	remote     ConnParams
	statConn   connection
	info       Info
	end        End
	bad        int // unparsable remote candidates
	dataErr    int // RTP data a callee must not get
}

// leg is one connection of a call and what the call knows of it (SD58). It is made
// before its connection, whose events carry it, because pion may fire them before
// newConn returns; an event whose leg is no longer in legs is dropped.
type leg struct {
	device     DeviceID   // the remote device; 0 for a caller's parent until an answer binds it
	conn       connection // set once newConn returned
	up         bool       // ICE connected now
	acceptedRx bool       // a caller's: the device's accepted came before the leg connected (SD59)
	remote     ConnParams // a caller's: the device's answer
	pair       [2]string  // a caller's: the selected pair (local, remote)
	diag       string     // a caller's: SD13's key diagnosis
}

// newCallBase is what an incoming and an outgoing call share; begin starts it.
func newCallBase(cfg *Config, newConn connFactory, id CallID, peer Peer, onEnd func(*Call)) *Call {
	return &Call{
		id: id, peer: peer, cfg: cfg, newConn: newConn, onEnd: onEnd,
		in: make(chan func(), 64), stopped: make(chan struct{}), done: make(chan struct{}),
		connected: make(chan struct{}), accepted: make(chan struct{}), ready: make(chan struct{}),
		rx:    media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax)),
		state: stOffered,
	}
}

// begin starts the signaller, the ring timer and the goroutine.
func (c *Call) begin() {
	c.sig = newSignaller(func(ctx context.Context, m Message) error { return c.cfg.Send(ctx, c.peer, m) }, c.cfg.timers.send, c.log)
	c.ringTimer = time.NewTimer(c.cfg.timers.ring)
	go c.run()
}

func newCall(cfg *Config, newConn connFactory, env Envelope, m Message, remote ConnParams, onEnd func(*Call)) *Call {
	c := newCallBase(cfg, newConn, m.CallID, env.From, onEnd)
	c.peerDevice, c.video, c.remote = env.FromDevice, m.Video, remote
	c.log = cfg.Log.With().Stringer("call", c.id).Str("peer", shortACI(env.From.ACI)).
		Uint32("device", uint32(env.FromDevice)).Logger()
	c.info.Offered, c.info.OfferAge = time.Now(), env.Age
	c.limitVideo(remote, [2]string{})
	c.begin()
	return c
}

// ID is the call id, chosen by the caller.
func (c *Call) ID() CallID { return c.id }

// Peer is the calling account; for an outgoing call, the called one.
func (c *Call) Peer() Peer { return c.peer }

// PeerDevice is the calling device; for an outgoing call, the device that accepted (0
// until then).
func (c *Call) PeerDevice() DeviceID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peerDevice
}

// Video reports a video offer (for an outgoing call, ours).
func (c *Call) Video() bool { return c.video }

// Remote is the peer's V4 from the offer; for an outgoing call, from the accepting
// device's answer (zero until the accept).
func (c *Call) Remote() ConnParams {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.remote
}

// Connected closes when ICE first connects; for an outgoing call, at the first callee
// device's connect, whether or not it accepted (RingRTC's RemoteRinging).
func (c *Call) Connected() <-chan struct{} { return c.connected }

// Accepted closes when our accept went out (callee), or when the peer's came on a
// connected device (caller, SD59): media flows from then on.
func (c *Call) Accepted() <-chan struct{} { return c.accepted }

// Ready closes when the first inbound audio packet is decoded.
func (c *Call) Ready() <-chan struct{} { return c.ready }

// Ended closes when the end is decided, in the loop pass that ended the call: End is
// final from then on. Done closes later, once the connection is closed and the last
// signalling message went out (up to one send's deadline, 15 s).
func (c *Call) Ended() <-chan struct{} { return c.stopped }

// Done closes when the call has ended and everything of it is gone.
func (c *Call) Done() <-chan struct{} { return c.done }

// End is how the call ended; final once Ended is closed.
func (c *Call) End() End {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end
}

// Play sets our audio, pulled 60 ms at a time after the accept; nil = silence.
func (c *Call) Play(src media.Source) { c.play.Set(src) }

// AudioOut is the peer's audio at 16 kHz; one puller.
func (c *Call) AudioOut() media.Source { return c.rx }

// Stats returns the counters since the previous call.
func (c *Call) Stats() Stats {
	c.mu.Lock()
	conn := c.statConn
	bad, dataErr := c.bad, c.dataErr
	c.bad, c.dataErr = 0, 0
	c.mu.Unlock()
	var s Stats
	if conn != nil {
		s = conn.stats()
	}
	s.Rx = c.rx.Take()
	s.BadLines += bad
	s.DataErrors += dataErr
	return s
}

// Info returns the call's times, selected pair, peer status and key diagnosis.
func (c *Call) Info() Info {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.info
}

// exec runs f on the call's goroutine; false once the call takes no more input.
func (c *Call) exec(f func()) bool {
	select {
	case c.in <- f:
		return true
	case <-c.stopped:
		return false
	}
}

// call runs f on the call's goroutine and waits for its result; ErrEnded once the call
// takes no more input.
func (c *Call) call(f func() error) error {
	res := make(chan error, 1)
	if !c.exec(func() { res <- f() }) {
		return ErrEnded
	}
	select {
	case err := <-res:
		return err
	case <-c.stopped:
		// f may have ended the call itself; its result is then already there.
		select {
		case err := <-res:
			return err
		default:
			return ErrEnded
		}
	}
}

// Proceed answers and starts ICE; before it nothing is sent. Not for an outgoing call.
func (c *Call) Proceed() error {
	if c.outgoing {
		return errNotIncoming
	}
	return c.call(c.proceed)
}

// Accept is the user's accept, held until ICE is connected (SD10). Not for an outgoing
// call.
func (c *Call) Accept() error {
	if c.outgoing {
		return errNotIncoming
	}
	return c.call(c.acceptCall)
}

// Hangup is the user's end (SD8). Before the accept it is a decline on every one of our
// account's devices: the caller turns our NORMAL into DECLINED for the others
// (rr/core/call_fsm.rs:654-659). After it, the end of the call. It returns once the end
// is decided, not at Done: End is then EndLocal (unless the call had ended before), and
// Ended closes right after, in the same loop pass. On an ended call it returns at once.
// For an outgoing call it is the cancel before the accept and the end after it: NORMAL
// to every callee device either way (SD61).
func (c *Call) Hangup(reason string) {
	_ = c.call(func() error { c.finish(End{Kind: EndLocal, Reason: reason}, true); return nil })
}

// Drop is any other end (SD8): an error, a shutdown. Silent before the accept, so the
// account's other devices keep ringing (rr/core/call.rs:766-776); NORMAL after it. An
// outgoing call sends NORMAL before the accept too, once its offer was queued, so the
// callee stops ringing (SD61). It returns as Hangup does.
func (c *Call) Drop(reason string) {
	_ = c.call(func() error {
		c.drop(reason)
		return nil
	})
}

func (c *Call) run() {
	defer guard.Recover(c.log, nil) // cleanup's: the rest is guarded
	defer c.ringTimer.Stop()
	for {
		select {
		case f := <-c.in:
			c.guarded(f)
		case <-c.ringTimer.C:
			if c.state < stAccepted {
				// A callee's is silent, unlike RingRTC's callee (call_manager.rs:2671-2680):
				// the caller's own 60 s timer ends the ring on every device anyway. A
				// caller's sends NORMAL (call_manager.rs:2671-2696, SD63).
				c.guarded(func() { c.finish(End{Kind: EndTimeout}, c.outgoing && c.offerQueued) })
			}
		}
		if c.state == stEnded {
			c.cleanup()
			return
		}
	}
}

// guarded runs f, whose panic ends only this call (Endpoint.handleGuarded). A waiting
// caller of f (call) then gets ErrEnded.
func (c *Call) guarded(f func()) {
	defer guard.Recover(c.log, c.fail)
	f()
}

// drop is Drop on the call's goroutine.
func (c *Call) drop(reason string) {
	c.finish(End{Kind: EndDropped, Reason: reason}, c.state == stAccepted || c.outgoing && c.offerQueued)
}

// fail ends the call after a panic.
func (c *Call) fail() { c.drop(guard.ErrPanic.Error()) }

func (c *Call) proceed() error {
	switch c.state {
	case stEnded:
		return ErrEnded
	case stOffered:
	default:
		return ErrProceeded
	}
	l := &leg{device: c.peerDevice}
	conn, err := c.newConn(c.connConfig(l))
	if err != nil {
		c.finish(End{Kind: EndDropped, Reason: fmt.Sprintf("connection: %v", err)}, false)
		return err
	}
	l.conn = conn
	c.legs = append(c.legs, l)
	c.conn = conn
	c.mu.Lock()
	c.statConn = conn
	c.info.Proceeded = time.Now()
	c.mu.Unlock()
	// The answer goes first; candidates gathered meanwhile queue behind it (SD18).
	c.sig.push(Message{Kind: KindAnswer, CallID: c.id, Opaque: encodeOfferAnswer(conn.local()), Destination: c.peerDevice})
	if err := conn.start(c.remote, c.peer.Identity); err != nil {
		c.finish(End{Kind: EndDropped, Reason: fmt.Sprintf("ICE: %v", err)}, false)
		return err
	}
	c.state = stConnecting
	for _, cand := range c.queuedICE {
		c.addRemote(c.conn, cand)
	}
	c.queuedICE = nil
	return nil
}

// connConfig is the connection config of l: a callee's one, or one of a caller's (the
// shared local, our role as caller, the device in its log).
func (c *Call) connConfig(l *leg) connConfig {
	r, log := roleCallee, c.log
	if c.outgoing {
		r = roleCaller
		if l.device != 0 {
			log = log.With().Uint32("device", uint32(l.device)).Logger()
		}
	}
	var video *videoHooks
	if c.cfg.Video {
		video = &c.videoIO
	}
	return connConfig{
		video: video,
		role:  r, callID: c.id, device: l.device, identity: c.cfg.Identity, local: c.local,
		servers: c.cfg.ICEServers, relay: c.cfg.RelayOnly, rtcp: c.cfg.RTCP,
		timers: c.cfg.timers, clock: c.cfg.clock, log: log,
		audioOut: c.rx, play: &c.play,
		events:  c.legEvents(l),
		iceOpts: c.cfg.iceOpts,
	}
}

func (c *Call) acceptCall() error {
	switch c.state {
	case stEnded:
		return ErrEnded
	case stOffered:
		return ErrNotProceeded
	case stAccepted:
		return nil
	case stConnecting:
		if !c.acceptQueued {
			c.acceptQueued = true
			c.log.Info().Msg("signal accept queued until ICE connects")
		}
		return nil
	}
	return c.doAccept()
}

// doAccept sends the accept, held until ICE was connected because an accept sent
// before is lost (SR4; RingRTC accepts only in ConnectedBeforeAccepted,
// rr/common/mod.rs:206-216).
func (c *Call) doAccept() error {
	if err := c.conn.accept(); err != nil {
		c.finish(End{Kind: EndDropped, Reason: fmt.Sprintf("accept: %v", err)}, false)
		return err
	}
	c.state = stAccepted
	c.ringTimer.Stop()
	now := time.Now()
	c.mu.Lock()
	c.info.Accepted = now
	connected := c.info.Connected
	c.mu.Unlock()
	close(c.accepted)
	c.log.Info().Int64("after_connect_ms", now.Sub(connected).Milliseconds()).Msg("signal accepted (sent over RTP data)")
	return nil
}

// legEvents is l's connConfig.events: each event runs on the call's goroutine.
func (c *Call) legEvents(l *leg) func(connEvent) {
	return func(ev connEvent) { c.exec(func() { c.onConnEvent(l, ev) }) }
}

func (c *Call) onConnEvent(l *leg, ev connEvent) {
	if c.state == stEnded || !slices.Contains(c.legs, l) {
		return
	}
	switch ev.kind {
	case evCandidate:
		dest := c.peerDevice
		if c.outgoing && l == c.parent {
			dest = 0 // the parent's candidates are broadcast, a child's targeted (SD58)
		} else if c.outgoing {
			dest = l.device
		}
		c.sig.pushICE(Message{Kind: KindICE, CallID: c.id, Destination: dest}, ev.opaque)
	case evICE:
		c.legLog(l, c.log.Info()).Stringer("state", ev.state).Msg("signal ICE state")
		if c.outgoing {
			c.dialICEState(l, ev.state)
		} else {
			c.onICE(l, ev.state)
		}
	case evPair:
		l.pair = [2]string{ev.local, ev.remote}
		if !c.outgoing || l == c.infoLeg {
			c.mu.Lock()
			c.info.Local, c.info.Remote = ev.local, ev.remote
			c.mu.Unlock()
		}
		if !c.outgoing || l == c.active {
			c.videoIO.setLimit(func(s *sendLimit) { s.relayed = relayed(l.pair) })
		}
		c.legLog(l, c.log.Info()).Str("local", ev.local).Str("remote", ev.remote).Msg("signal ICE selected pair")
	case evData:
		if c.outgoing {
			c.dialData(l, ev.data)
		} else {
			c.onData(ev.data)
		}
	case evReady:
		if c.outgoing && l != c.active {
			return // only the winner's media starts (SD59)
		}
		select {
		case <-c.ready:
		default:
			close(c.ready)
			c.log.Info().Int64("after_accept_ms", c.sinceAccept()).Msg("signal media flowing (first inbound packet decoded)")
		}
	case evSound:
		if !c.outgoing || l == c.active {
			c.log.Info().Int64("after_accept_ms", c.sinceAccept()).Msg("signal first sound decoded")
		}
	case evPanic:
		c.fail()
	case evDiagnosis:
		l.diag = ev.text
		if !c.outgoing || l == c.infoLeg {
			c.mu.Lock()
			c.info.KeyDiagnosis = ev.text
			c.mu.Unlock()
		}
		c.legLog(l, c.log.Warn()).Str("diagnosis", ev.text).Msg("signal SRTP: inbound packets fail authentication")
	}
}

// sinceAccept is for the log, in ms.
func (c *Call) sinceAccept() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Since(c.info.Accepted).Milliseconds()
}

// legLog adds a caller's leg device to a line; a callee's log has its one device already.
func (c *Call) legLog(l *leg, e *zerolog.Event) *zerolog.Event {
	if c.outgoing {
		e = e.Uint32("device", uint32(l.device))
	}
	return e
}

func (c *Call) onICE(l *leg, s iceState) {
	switch s {
	case iceConnected:
		l.up = true
		if c.state != stConnecting {
			return // a reconnect: the call goes on
		}
		c.state = stConnected
		c.mu.Lock()
		c.info.Connected = time.Now()
		c.mu.Unlock()
		close(c.connected)
		if c.acceptQueued {
			_ = c.doAccept()
		}
	case iceDisconnected:
		l.up = false
	case iceFailed:
		l.up = false
		// After the accept the peer is told by signalling; before it nothing is sent.
		c.finish(End{Kind: EndICEFailed}, c.state == stAccepted)
	}
}

// remoteICE takes the peer's candidates from signalling.
func (c *Call) remoteICE(from DeviceID, updates [][]byte) {
	if c.state == stEnded {
		return
	}
	c.log.Info().Uint32("from_device", uint32(from)).Int("n", len(updates)).Strs("types", ICEKinds(updates)).Msg("signal ICE candidates received")
	if c.outgoing {
		c.dialICE(from, updates)
		return
	}
	if from != c.peerDevice {
		c.log.Info().Uint32("from_device", uint32(from)).Msg("signal ICE ignored: another device of the peer")
		return
	}
	c.eachCandidate(updates, func(cand Candidate) {
		if c.state == stOffered {
			c.queuedICE = append(c.queuedICE, cand)
			return
		}
		c.addRemote(c.conn, cand)
	})
}

// eachCandidate runs f on each added candidate of updates; unparsable ones are counted
// (the first logged), removals skipped.
func (c *Call) eachCandidate(updates [][]byte, f func(Candidate)) {
	for _, b := range updates {
		cand, err := ParseICE(b)
		switch {
		case err != nil || (cand.Line != "" && cand.Type == ""):
			c.mu.Lock()
			c.bad++
			c.mu.Unlock()
			if !c.badLogged {
				c.badLogged = true
				c.log.Warn().Err(err).Str("line", cand.Line).Msg("signal unparsable remote candidate")
			}
			continue
		case cand.Line == "":
			// A removal: pion cannot remove a remote candidate, and a stale one only
			// fails its checks (RingRTC removes it, rr/core/connection.rs:1393-1438).
			continue
		}
		f(cand)
	}
}

func (c *Call) addRemote(conn connection, cand Candidate) {
	if err := conn.addRemote(cand); err != nil {
		c.log.Warn().Err(err).Str("type", cand.Type).Msg("signal remote candidate not added")
	}
}

// remoteHangup applies the callee's table (SD9, rr/core/call_fsm.rs:596-716) to a
// hangup from signalling or RTP data.
func (c *Call) remoteHangup(from DeviceID, t HangupType, device DeviceID, via string) {
	if c.state == stEnded {
		return
	}
	if c.outgoing {
		c.dialHangup(from, t, device, via)
		return
	}
	ev := c.log.Info().Stringer("type", t).Uint32("hangup_device", uint32(device)).Str("via", via)
	switch {
	case from != c.peerDevice:
		ev.Str("why", "another device").Msg("signal hangup ignored")
		return
	case t != HangupNormal && device == c.cfg.Device:
		// Our own end, echoed by the caller to its other callees.
		ev.Str("why", "our own").Msg("signal hangup ignored")
		return
	}
	ev.Msg("signal hangup received")
	end := End{Kind: EndRemote, Via: via}
	switch t {
	case HangupAccepted:
		end.Kind, end.Device = EndAcceptedElsewhere, device
	case HangupDeclined:
		end.Kind, end.Device = EndDeclinedElsewhere, device
	case HangupBusy:
		end.Kind, end.Device = EndBusyElsewhere, device
	case HangupNormal:
	default:
		// RingRTC: unexpected for a callee, but it still ends the call.
		c.log.Warn().Stringer("type", t).Msg("signal unexpected hangup type for a callee")
	}
	c.finish(end, false)
}

// onData handles one RTP data message (SD11): in every state, unlike RingRTC's callee,
// so a hangup by RTP data ends the ring as soon as it arrives.
func (c *Call) onData(m dataMessage) {
	if m.accepted != nil {
		c.mu.Lock()
		c.dataErr++
		c.mu.Unlock()
		c.log.Warn().Msg("signal accepted received as callee (protocol error)")
	}
	if h := m.hangup; h != nil {
		if t, dev, ok := c.readDataHangup(h); ok {
			c.remoteHangup(c.peerDevice, t, dev, "rtp data")
			if c.state == stEnded {
				return
			}
		}
	}
	c.takeStatus(m)
}

// readDataHangup reads an RTP data hangup; false (logged) for another call's.
func (c *Call) readDataHangup(h *dataHangup) (t HangupType, dev DeviceID, ok bool) {
	if h.id == nil || CallID(*h.id) != c.id {
		c.log.Info().Msg("signal RTP data hangup for another call ignored")
		return 0, 0, false
	}
	t = HangupNormal // RingRTC maps an unknown type to NORMAL (rr/core/connection.rs:2014-2021)
	if h.typ != nil && *h.typ >= 0 && *h.typ <= int32(HangupNeedPermission) {
		t = HangupType(*h.typ)
	}
	if h.device != nil && t != HangupNormal {
		dev = DeviceID(*h.device)
	}
	return t, dev, true
}

// takeStatus applies RTP data's sender and receiver status.
func (c *Call) takeStatus(m dataMessage) {
	// A status counts only with a seqnum, a later one than the last of its kind, and
	// our call id (rr/core/connection.rs:2026, connection_fsm.rs:590-630).
	later := func(last **uint64, id *uint64) bool {
		if m.seqnum == nil || id == nil || CallID(*id) != c.id || *last != nil && *m.seqnum <= **last {
			return false
		}
		*last = ptr(*m.seqnum)
		return true
	}
	if s := m.senderStatus; s != nil && later(&c.senderSeq, s.id) {
		st := fmt.Sprintf("audio=%s video=%s screen=%s", onOff(s.audio), onOff(s.video), onOff(s.screen))
		if st != c.peerStatus {
			c.peerStatus = st
			c.mu.Lock()
			c.info.PeerStatus = st
			c.mu.Unlock()
			c.log.Info().Str("audio", onOff(s.audio)).Str("video", onOff(s.video)).Str("screen", onOff(s.screen)).
				Msg("signal peer status")
		}
		if s.video != nil {
			c.videoIO.setCamera(*s.video)
		}
	}
	if r := m.receiverStatus; r != nil && later(&c.receiverSeq, r.id) && r.maxBitrate != nil {
		c.videoIO.setLimit(func(s *sendLimit) { s.remote = r.maxBitrate })
		if *r.maxBitrate != c.recvStatus {
			c.recvStatus = *r.maxBitrate
			c.log.Info().Uint64("max_bitrate_bps", c.recvStatus).Msg("signal peer receiver status")
		}
	}
}

// limitVideo sets the send limit from the peer's V4 and the selected pair ("" = none yet).
func (c *Call) limitVideo(remote ConnParams, pair [2]string) {
	c.videoIO.setLimit(func(s *sendLimit) {
		if remote.MaxBitrate > 0 {
			s.remote = &remote.MaxBitrate
		}
		s.relayed = relayed(pair)
	})
}

func onOff(b *bool) string {
	switch {
	case b == nil:
		return "-"
	case *b:
		return "on"
	}
	return "off"
}

// replace ends the call because its caller device called again with a new id
// (RingRTC's ReCall, rr/core/call_manager.rs:2250-2262), silently. Unlike Hangup and
// Drop it does not wait: the endpoint's goroutine goes on with the new offer.
func (c *Call) replace() {
	c.exec(func() { c.finish(End{Kind: EndReplaced}, false) })
}

// finish ends the call once: with sendHangup, NORMAL goes by RTP data (on each
// connected leg) and by signalling, broadcast to every device of the peer
// (rr/core/call_manager.rs:1255-1274).
func (c *Call) finish(end End, sendHangup bool) { c.finishWith(end, sendHangup, HangupNormal, 0) }

// finishWith is finish with the hangup's type and device: a caller tells the other callee
// devices of device's DECLINED, BUSY or NEED_PERMISSION (SD60), by RTP data on every
// connected leg but device's and once by broadcast signalling, which device drops as its
// own echo.
func (c *Call) finishWith(end End, sendHangup bool, t HangupType, device DeviceID) {
	if c.state == stEnded {
		return
	}
	// Decided before anything is sent: a panic in a send leaves an ended call.
	end.SentHangup = sendHangup
	c.state = stEnded
	c.mu.Lock()
	c.end = end
	c.mu.Unlock()
	if sendHangup {
		for _, l := range c.legs {
			if l.up && (t == HangupNormal || l.device != device) {
				l.conn.hangup(t, device)
			}
		}
		c.sig.push(Message{Kind: KindHangup, CallID: c.id, Hangup: t, HangupDevice: device})
	}
}

// cleanup runs once on the goroutine after finish: it stops taking input, closes the
// connections and waits for the last signalling message.
func (c *Call) cleanup() {
	defer close(c.done)
	defer func() {
		if c.onEnd != nil {
			c.onEnd(c)
		}
	}()
	close(c.stopped)
	c.sig.close()
	for _, l := range c.legs {
		l.conn.close()
	}
	c.closing.Wait()
	if c.local != nil {
		c.local.clear() // the call's reference; each leg dropped its own at close (SD58)
	}
	<-c.sig.done
	end := c.End()
	c.log.Info().Stringer("end", end).Bool("sent_hangup", end.SentHangup).Msg("signal call ended")
}
