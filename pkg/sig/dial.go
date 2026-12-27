package sig

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
)

// The caller's limits (SD58, SD60).
const (
	maxDevices       = 8  // callee devices an outgoing call builds connections for
	pendICEPerDevice = 64 // candidates kept for a device before its answer
)

var errEndpointClosed = errors.New("sig: the endpoint is closed")

// randomCallID is a caller's call id: random and never 0 (rr/core/call_manager.rs:1336-1362).
func randomCallID() (CallID, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, err
		}
		if id := CallID(binary.LittleEndian.Uint64(b[:])); id != 0 {
			return id, nil
		}
	}
}

// Dial calls to's account (SD57): one Offer, broadcast to every device of it, and one
// connection per device that answers (forking, SD58). It returns once the offer went
// out, with the call ringing; the call's 60 s ring timer runs from before the send. A
// send error ends the call silently and is Dial's error. If ctx ends first, the call
// is dropped (NORMAL queued behind the offer, so End.SentHangup is true even if the
// offer's send fails later and the NORMAL with it) and Dial returns ctx's error. to.Identity
// is not used: each answer's Envelope carries its device's identity key. video makes
// it a video offer, which rings as a video call and changes nothing else; it needs
// Config.Video (ErrNoVideo). offering, if not nil, is told the call's id before its offer
// can go out: the callee's messages may come before Dial returns, also when Dial fails.
func (e *Endpoint) Dial(ctx context.Context, to Peer, video bool, offering func(CallID)) (*Call, error) {
	if video && !e.cfg.Video {
		return nil, ErrNoVideo
	}
	id, err := e.newID()
	if err != nil {
		return nil, fmt.Errorf("sig: call id: %w", err)
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errEndpointClosed
	}
	cfg := e.cfg
	cfg.ICEServers = e.servers
	e.mu.Unlock()
	c := newOutgoingCall(&cfg, id, to, video, e.callEnded)

	// Registered before the offer is queued, so every answer finds the call.
	reg := make(chan error, 1)
	select {
	case e.reqs <- func() { reg <- e.register(c) }:
		err = <-reg
	case <-e.quit:
		err = errEndpointClosed
	}
	if err != nil {
		c.Drop("not registered") // silent: nothing was queued
		return nil, err
	}
	if offering != nil {
		offering(id)
	}

	var res <-chan error
	if err := c.call(func() (err error) { res, err = c.dial(); return err }); err != nil {
		if errors.Is(err, ErrEnded) { // ended before its offer, by glare or Drop
			return nil, fmt.Errorf("%w before its offer: %s", ErrEnded, c.End())
		}
		return nil, err
	}
	select {
	case err := <-res:
		if err != nil {
			// The signaller closed itself first: nothing queued behind the offer goes out.
			_ = c.call(func() error {
				c.finish(End{Kind: EndDropped, Reason: "offer not sent: " + err.Error()}, false)
				return nil
			})
			return nil, fmt.Errorf("sig: offer not sent: %w", err)
		}
		return c, nil
	case <-ctx.Done():
		c.Drop("interrupted")
		return nil, ctx.Err()
	}
}

// register runs on the endpoint's goroutine.
func (e *Endpoint) register(c *Call) error {
	if e.calls[c.id] != nil {
		return fmt.Errorf("sig: call id %s is in use", c.id)
	}
	delete(e.pending, c.id) // another account's messages for an unknown id: not ours
	e.calls[c.id] = c
	return nil
}

func newOutgoingCall(cfg *Config, id CallID, to Peer, video bool, onEnd func(*Call)) *Call {
	c := newCallBase(cfg, cfg.newConn, id, to, onEnd)
	c.outgoing, c.video = true, video
	c.local = &localParams{}
	c.devices = map[DeviceID]bool{}
	c.pendICE = map[DeviceID][]Candidate{}
	c.log = cfg.Log.With().Stringer("call", id).Str("peer", shortACI(to.ACI)).Str("role", "caller").Logger()
	c.begin()
	return c
}

// dial builds the parent connection and queues the offer ahead of its candidates
// (SD57.3); the channel gets the offer's send result.
func (c *Call) dial() (<-chan error, error) {
	if c.state == stEnded {
		return nil, ErrEnded
	}
	l := &leg{}
	conn, err := c.newConn(c.connConfig(l))
	if err != nil {
		c.finish(End{Kind: EndDropped, Reason: fmt.Sprintf("connection: %v", err)}, false)
		return nil, err
	}
	l.conn = conn
	c.legs = append(c.legs, l)
	c.parent = l
	c.offerQueued = true
	c.mu.Lock()
	c.statConn = conn
	c.info.Offered = time.Now()
	c.mu.Unlock()
	res := c.sig.pushWait(Message{Kind: KindOffer, CallID: c.id, Video: c.video, Opaque: encodeOfferAnswer(conn.local())})
	c.log.Info().Bool("video", c.video).Object("v4", conn.local()).Msg("signal offer queued")
	return res, nil
}

// legOf is the current leg of device; nil if there is none.
func (c *Call) legOf(device DeviceID) *leg {
	for _, l := range c.legs {
		if l.device == device {
			return l
		}
	}
	return nil
}

// remoteAnswer takes device's answer (SD60): the first one binds the parent, every later
// device gets a child with the same local; a repeat is a no-op. A device whose answer is
// unparsable, or whose connection fails to build or start, is left out.
func (c *Call) remoteAnswer(device DeviceID, peer IdentityKey, opaque []byte) {
	if c.state == stEnded {
		return
	}
	log := c.log.With().Uint32("from_device", uint32(device)).Logger()
	switch {
	case c.state == stAccepted:
		log.Info().Msg("signal answer ignored: the call is accepted")
		return
	case c.devices[device]:
		log.Debug().Msg("signal answer repeated")
		return
	case peer == IdentityKey{}:
		log.Warn().Msg("signal answer ignored: no identity key for its sender")
		return
	case len(c.devices) >= maxDevices:
		log.Warn().Int("max", maxDevices).Msg("signal answer ignored: too many callee devices")
		return
	}
	c.devices[device] = true
	if len(c.devices) == 1 {
		c.mu.Lock()
		c.info.Proceeded = time.Now()
		c.mu.Unlock()
	}
	queued := c.pendICE[device]
	delete(c.pendICE, device)
	remote, err := ParseAnswer(opaque)
	if err != nil {
		log.Warn().Err(err).Msg("signal answer unparsable: the device is left out")
		c.deviceFailed(device, "unparsable answer")
		return
	}
	l := c.parent
	if l != nil && l.device == 0 {
		l.device = device
	} else {
		l = &leg{device: device}
		conn, err := c.newConn(c.connConfig(l))
		if err != nil {
			log.Warn().Err(err).Msg("signal connection not built: the device is left out")
			c.deviceFailed(device, fmt.Sprintf("connection: %v", err))
			return
		}
		l.conn = conn
		c.legs = append(c.legs, l)
	}
	l.remote = remote
	if err := l.conn.start(remote, peer); err != nil {
		log.Warn().Err(err).Msg("signal connection not started: the device is left out")
		c.dropLeg(l)
		c.deviceFailed(device, fmt.Sprintf("ICE: %v", err))
		return
	}
	log.Info().Bool("parent", l == c.parent).Object("v4", remote).Int("queued_ice", len(queued)).Msg("signal answer received")
	for _, cand := range queued {
		c.addRemote(l.conn, cand)
	}
}

// dropLeg removes l and closes its connection off the goroutine: pion's close waits for
// its callbacks, which may wait for this goroutine (SD58). Its queued events are dropped
// as no longer current.
func (c *Call) dropLeg(l *leg) {
	c.legs = slices.DeleteFunc(c.legs, func(x *leg) bool { return x == l })
	if l == c.parent {
		c.parent = nil // a parent whose ICE failed while a child was left: the next answer gets a child
	}
	if l == c.infoLeg {
		c.infoLeg = nil
	}
	c.closing.Go(func() {
		defer guard.Recover(c.log, nil)
		l.conn.close()
	})
}

// deviceFailed ends the call before the accept once no answering device has a connection
// left, whatever the failure (RingRTC: the last child's failure ends the call,
// rr/core/call.rs:847-878). So the first answering device's failure ends it, even if
// another device would answer later: as RingRTC's ICE rule, and RingRTC ends the call
// at any bad answer anyway (SD60).
func (c *Call) deviceFailed(device DeviceID, why string) {
	if c.state == stAccepted || c.state == stEnded {
		return
	}
	for _, l := range c.legs {
		if l.device != 0 {
			return
		}
	}
	reason := ""
	if why != "" {
		reason = fmt.Sprintf("device %d: %s", device, why)
	}
	c.finish(End{Kind: EndICEFailed, Reason: reason}, true)
}

// dialICE takes a callee device's candidates from signalling (SD60): to its connection,
// kept until its answer if it has none, ignored for a device left out; after the accept
// only the winner's count.
func (c *Call) dialICE(device DeviceID, updates [][]byte) {
	if c.state == stAccepted && device != c.peerDevice {
		c.log.Info().Uint32("from_device", uint32(device)).Msg("signal ICE ignored: another device of the peer")
		return
	}
	if l := c.legOf(device); l != nil {
		c.eachCandidate(updates, func(cand Candidate) { c.addRemote(l.conn, cand) })
		return
	}
	if c.devices[device] {
		c.log.Debug().Uint32("from_device", uint32(device)).Msg("signal ICE ignored: the device is left out")
		return
	}
	if _, ok := c.pendICE[device]; !ok && len(c.pendICE) >= maxDevices {
		c.log.Debug().Uint32("from_device", uint32(device)).Msg("signal ICE ignored: too many callee devices")
		return
	}
	c.eachCandidate(updates, func(cand Candidate) {
		if q := c.pendICE[device]; len(q) < pendICEPerDevice {
			c.pendICE[device] = append(q, cand)
		}
	})
}

// dialICEState is a caller leg's ICE state: the first connect closes Connected, a parked
// accept wins at its leg's connect (SD59); a failure before the accept leaves only that
// device out, after it the winner's ends the call.
func (c *Call) dialICEState(l *leg, s iceState) {
	switch s {
	case iceConnected:
		l.up = true
		select {
		case <-c.connected:
		default:
			c.mu.Lock()
			c.info.Connected = time.Now()
			c.mu.Unlock()
			close(c.connected)
		}
		if c.infoLeg == nil {
			c.setInfoLeg(l)
		}
		if c.state != stAccepted && l.acceptedRx {
			c.win(l)
		}
	case iceDisconnected:
		l.up = false
	case iceFailed:
		l.up = false
		if c.state == stAccepted {
			c.finish(End{Kind: EndICEFailed}, true) // only the winner is left
			return
		}
		c.log.Warn().Uint32("device", uint32(l.device)).Msg("signal ICE failed for a callee device: it is left out")
		c.dropLeg(l)
		c.deviceFailed(l.device, "")
	}
}

// setInfoLeg makes l the leg Info shows: its pair and key diagnosis, empty until l has
// them, never another leg's (SD59).
func (c *Call) setInfoLeg(l *leg) {
	c.infoLeg = l
	c.mu.Lock()
	c.info.Local, c.info.Remote = l.pair[0], l.pair[1]
	c.info.KeyDiagnosis = l.diag
	c.mu.Unlock()
}

// dialData is one RTP data message on a caller leg: the accepted (SD59), a hangup as
// from signalling, the statuses only from the winner.
func (c *Call) dialData(l *leg, m dataMessage) {
	if a := m.accepted; a != nil && a.id != nil && CallID(*a.id) == c.id {
		switch {
		case c.state == stAccepted:
			// The winner re-sends its accept every second; the losers are gone.
		case l.up:
			c.win(l)
		case !l.acceptedRx:
			l.acceptedRx = true
			c.log.Info().Uint32("device", uint32(l.device)).Msg("signal accepted by a callee device before its ICE connected: held until it does")
		}
	}
	if h := m.hangup; h != nil {
		if t, dev, ok := c.readDataHangup(h); ok {
			c.remoteHangup(l.device, t, dev, "rtp data")
			if c.state == stEnded {
				return
			}
		}
	}
	if l == c.active {
		c.takeStatus(m)
	}
}

// win makes l the call's connection (SD59): Accepted, media, ACCEPTED to the others,
// the losers closed.
func (c *Call) win(l *leg) {
	k := l.device
	c.state = stAccepted
	c.active, c.conn = l, l.conn
	c.ringTimer.Stop()
	now := time.Now()
	c.mu.Lock()
	c.peerDevice, c.remote = k, l.remote
	c.statConn = l.conn
	c.info.Accepted = now
	offered := c.info.Offered
	c.mu.Unlock()
	if c.infoLeg != l {
		c.setInfoLeg(l)
	}
	c.limitVideo(l.remote, l.pair)
	close(c.accepted)
	l.conn.startMedia()
	for _, o := range c.legs {
		if o != l && o.up {
			o.conn.hangup(HangupAccepted, k)
		}
	}
	// The signalling copy stops callees that ignore RTP data before their own accept;
	// it goes ahead of the ICE that is left, and the losers' ICE is dropped (SD58).
	parentWon := l == c.parent
	c.sig.dropICE(func(d DeviceID) bool { return parentWon && d == 0 || !parentWon && d == k })
	c.sig.pushAhead(Message{Kind: KindHangup, CallID: c.id, Hangup: HangupAccepted, HangupDevice: k})
	for _, o := range slices.Clone(c.legs) {
		if o != l {
			c.dropLeg(o)
		}
	}
	c.pendICE = nil
	c.log.Info().Uint32("device", uint32(k)).Int64("after_offer_ms", now.Sub(offered).Milliseconds()).
		Msg("signal accepted by the callee")
}

// dialHangup applies the caller's table (SD60, rr/core/call_fsm.rs:596-716) to device's
// hangup from signalling or RTP data.
func (c *Call) dialHangup(device DeviceID, t HangupType, hangupDevice DeviceID, via string) {
	ev := c.log.Info().Uint32("from_device", uint32(device)).Stringer("type", t).
		Uint32("hangup_device", uint32(hangupDevice)).Str("via", via)
	if c.state == stAccepted {
		if device != c.peerDevice {
			ev.Str("why", "another device").Msg("signal hangup ignored")
			return
		}
		ev.Msg("signal hangup received")
		if t != HangupNormal && t != HangupNeedPermission {
			c.log.Warn().Stringer("type", t).Msg("signal unexpected hangup type for a caller")
		}
		c.finish(End{Kind: EndRemote, Via: via}, false)
		return
	}
	ev.Msg("signal hangup received")
	switch t {
	case HangupNormal:
		// A decline, or the device's own 60 s (rr/core/call_manager.rs:2671-2680).
		c.finishWith(End{Kind: EndDeclined, Device: device, Via: via}, true, HangupDeclined, device)
	case HangupNeedPermission:
		c.finishWith(End{Kind: EndNeedPermission, Device: device, Via: via}, true, HangupNeedPermission, device)
	default:
		c.log.Warn().Stringer("type", t).Msg("signal unexpected hangup type for a caller")
		c.finish(End{Kind: EndRemote, Via: via}, false)
	}
}

// remoteBusy is device's Busy: before the accept it ends the call and BUSY goes to the
// others (rr/core/call_manager.rs:1881-1918); after it, it is ignored (our deviation: a
// stale Busy must not cut a bridged conversation).
func (c *Call) remoteBusy(device DeviceID) {
	if c.state == stEnded {
		return
	}
	if c.state == stAccepted {
		c.log.Info().Uint32("from_device", uint32(device)).Msg("signal busy ignored: the call is accepted")
		return
	}
	c.log.Info().Uint32("from_device", uint32(device)).Msg("signal busy received")
	c.finishWith(End{Kind: EndBusy, Device: device}, true, HangupBusy, device)
}

// glare is the endpoint's verdict that the callee's offer (from device) beats ours,
// re-checked here (SD62): not accepted, the call ends with NORMAL (silently if our offer
// was not queued yet: Dial registers the call first); accepted meanwhile, recall's rule
// applies.
func (c *Call) glare(device DeviceID) {
	switch c.state {
	case stEnded:
		return
	case stAccepted:
		c.recall(device)
		return
	}
	c.log.Info().Uint32("from_device", uint32(device)).Msg("signal glare: the callee's call wins")
	c.finish(End{Kind: EndGlare, Reason: "the callee's call won"}, c.offerQueued)
}

// recall is an offer from device of the callee after the accept: the winner calling
// again replaces our call, silently (ReCall); another device leaves it alone.
func (c *Call) recall(device DeviceID) {
	if c.state != stAccepted {
		return
	}
	if device != c.peerDevice {
		c.log.Info().Uint32("from_device", uint32(device)).Msg("signal offer from another callee device: the call goes on")
		return
	}
	c.finish(End{Kind: EndReplaced}, false)
}
