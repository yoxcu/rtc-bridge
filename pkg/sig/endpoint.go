package sig

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Endpoint limits (sg-plan §3.2).
const (
	receiveQueue   = 256 // received CallMessages waiting for the endpoint's goroutine
	pendingPerCall = 64  // messages kept for one unknown call id
	pendingCalls   = 16  // unknown call ids kept at once
)

// Endpoint is one linked device's 1:1 calls: it routes received call messages by call
// id, keeps messages that come before their offer, reports new offers and dials (Dial).
// One goroutine owns its state.
type Endpoint struct {
	cfg   Config // ICEServers is nil here: servers holds them
	log   zerolog.Logger
	newID func() (CallID, error) // Dial's call ids; tests pick their own

	mu         sync.Mutex
	onIncoming func(*Call)
	servers    []ICEServer // for the next offer; never changed in place
	closed     bool

	in    chan received
	reqs  chan func() // run on the goroutine: Dial's registration
	ended chan *Call
	quit  chan struct{}
	done  chan struct{}

	// Owned by the goroutine.
	calls   map[CallID]*Call
	pending map[CallID]*pending
}

type received struct {
	env  Envelope
	msgs []Message
	at   time.Time
	done chan struct{} // Flush's marker: no message, closed when its turn comes
}

// pending is what arrived for a call id before its offer (rr/core/call_manager.rs:261-320).
type pending struct {
	from  string // the sender's ACI: only its own offer takes them
	first time.Time
	msgs  []pendingMsg
}

type pendingMsg struct {
	device DeviceID
	m      Message
}

// NewEndpoint returns a running endpoint; Close stops it.
func NewEndpoint(cfg Config) (*Endpoint, error) {
	if cfg.Send == nil {
		return nil, errors.New("sig: Config.Send is nil")
	}
	if cfg.Device == 0 {
		return nil, errors.New("sig: Config.Device is 0")
	}
	if cfg.timers == (timers{}) {
		cfg.timers = defaultTimers
	}
	if cfg.newConn == nil {
		cfg.newConn = newPionConn
	}
	if cfg.clock == nil {
		cfg.clock = media.RealClock{}
	}
	servers := cloneICEServers(cfg.ICEServers)
	cfg.ICEServers = nil
	e := &Endpoint{
		cfg: cfg, log: cfg.Log, servers: servers, newID: randomCallID,
		in: make(chan received, receiveQueue), reqs: make(chan func()), ended: make(chan *Call),
		quit: make(chan struct{}), done: make(chan struct{}),
		calls: map[CallID]*Call{}, pending: map[CallID]*pending{},
	}
	go e.run()
	return e, nil
}

// OnIncoming sets the function told of every new offer; call it before the first
// Receive. f runs on the endpoint's goroutine: while it decides, the endpoint handles no
// other message, offer or Dial, so it must bound what it waits for.
func (e *Endpoint) OnIncoming(f func(*Call)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onIncoming = f
}

// SetICEServers replaces the ICE servers (fresh relay credentials) for the calls offered
// from now on. A call already offered keeps the servers of its offer.
func (e *Endpoint) SetICEServers(servers []ICEServer) {
	servers = cloneICEServers(servers)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.servers = servers
}

// HasICEServers reports whether a call offered now would have ICE servers. With RelayOnly
// a call cannot connect without them.
func (e *Endpoint) HasICEServers() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.servers) > 0
}

// RelayRefresh is how often a long-lived endpoint fetches its TURN relays again
// (RefreshServers): half their credentials' 12 h TTL (sg3-plan SD55, SR34).
const RelayRefresh = 6 * time.Hour

// relayRetry is how soon RefreshServers tries again after a failed fetch; it doubles
// with each failure in a row, up to the refresh interval.
const relayRetry = time.Minute

// RefreshServers fetches the ICE servers and sets them (SetICEServers), then fetches them
// again every interval on a goroutine until ctx ends (SD55). A failed fetch keeps the
// servers from before, warns, and is retried after relayRetry, doubling up to every, so a
// run whose first fetch failed does not go without relays for a whole interval. It returns
// the first fetch's error (the retries go on, so the relays may still come) and a channel
// that closes once the goroutine has returned; nothing is set after that. A fetch that
// returns after ctx ended sets nothing.
func (e *Endpoint) RefreshServers(ctx context.Context, every time.Duration,
	fetch func(context.Context) ([]ICEServer, error)) (done <-chan struct{}, err error) {
	update := func() (err error) {
		defer guard.Recover(e.log, func() { err = guard.ErrPanic })
		servers, err := fetch(ctx)
		if err = cmp.Or(err, ctx.Err()); err == nil {
			e.SetICEServers(servers)
		}
		return err
	}
	var retry time.Duration // the wait after the last failure; 0 after a success
	next := func(failed bool) time.Duration {
		switch {
		case !failed:
			retry = 0
			return every
		case retry == 0:
			retry = min(relayRetry, every)
		default:
			retry = min(2*retry, every)
		}
		return retry
	}
	err = update()
	ch := make(chan struct{})
	timer := time.NewTimer(next(err != nil))
	go func() {
		defer close(ch)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			err := update()
			if ctx.Err() != nil {
				return
			}
			wait := next(err != nil)
			if err != nil {
				e.log.Warn().Str("error", logid.Mask(err.Error())).Stringer("retry_in", wait).
					Msg("TURN relay refresh failed: keeping the relays from before")
			}
			timer.Reset(wait)
		}
	}()
	return ch, err
}

// cloneICEServers copies servers down to each URLs slice, so a caller changing its
// slices after NewEndpoint or SetICEServers changes nothing here.
func cloneICEServers(servers []ICEServer) []ICEServer {
	servers = slices.Clone(servers)
	for i := range servers {
		servers[i].URLs = slices.Clone(servers[i].URLs)
	}
	return servers
}

// Receive hands over the parts of one received CallMessage. It never blocks: a full
// queue drops them with a Warn.
func (e *Endpoint) Receive(env Envelope, msgs ...Message) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	select {
	case e.in <- received{env: env, msgs: msgs, at: time.Now()}:
	default:
		e.log.Warn().Str("peer", shortACI(env.From.ACI)).Int("parts", len(msgs)).Msg("signal receive queue full: call message dropped")
	}
}

// Flush waits until everything received before it has been handled, OnIncoming included. Its
// error is ctx's, or that the endpoint is closed; what was received may be handled later
// then, or never.
func (e *Endpoint) Flush(ctx context.Context) error {
	done := make(chan struct{})
	select {
	case e.in <- received{done: done}: // waits for room in a full queue
	case <-e.quit:
		return errEndpointClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-e.done:
		return errEndpointClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close drops every call ("shutdown"), waits until each is done, and stops the endpoint.
// An outgoing call's Drop sends NORMAL (SD61).
func (e *Endpoint) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		<-e.done
		return
	}
	e.closed = true
	e.mu.Unlock()
	close(e.quit)
	<-e.done
}

func (e *Endpoint) run() {
	defer close(e.done)
	tick := time.NewTicker(min(time.Second, e.cfg.timers.pending/4))
	defer tick.Stop()
	for {
		select {
		case r := <-e.in:
			for _, m := range r.msgs {
				e.handleGuarded(r, m)
			}
			if r.done != nil {
				close(r.done)
			}
		case f := <-e.reqs:
			f()
		case c := <-e.ended:
			if e.calls[c.id] == c {
				delete(e.calls, c.id)
			}
		case now := <-tick.C:
			e.expire(now)
		case <-e.quit:
			for _, c := range e.calls {
				c.Drop("shutdown")
			}
			for _, c := range e.calls {
				<-c.Done()
			}
			return
		}
	}
}

// callEnded is a call's onEnd: it runs on the call's goroutine.
func (e *Endpoint) callEnded(c *Call) {
	select {
	case e.ended <- c:
	case <-e.quit:
	}
}

// handleGuarded is handle, whose panic ends only the message's call: the endpoint may share
// its process with a text bridge, to which the message would come again after a restart.
func (e *Endpoint) handleGuarded(r received, m Message) {
	defer guard.Recover(e.log.With().Stringer("call", m.CallID).Logger(), func() {
		if c := e.calls[m.CallID]; c != nil {
			c.exec(c.fail)
		}
	})
	e.handle(r, m)
}

func (e *Endpoint) handle(r received, m Message) {
	env := r.env
	log := e.log.With().Stringer("call", m.CallID).Str("peer", shortACI(env.From.ACI)).
		Uint32("device", uint32(env.FromDevice)).Logger()
	// A message targeted at another of our devices is not ours (rrnode/Service.ts:1765-1771).
	if m.Destination != 0 && m.Destination != e.cfg.Device {
		if m.Kind == KindOffer {
			log.Info().Str("why", "for another device").Uint32("dest", uint32(m.Destination)).Msg("signal offer ignored")
		} else {
			log.Debug().Stringer("kind", m.Kind).Uint32("dest", uint32(m.Destination)).Msg("signal message for another device ignored")
		}
		return
	}
	switch m.Kind {
	case KindOffer:
		e.offer(log, r, m)
	case KindICE, KindHangup:
		c := e.calls[m.CallID]
		switch {
		case c == nil:
			e.keep(log, env, m, r.at)
		case c.peer.ACI != env.From.ACI:
			log.Warn().Stringer("kind", m.Kind).Msg("signal message from another account for a call ignored")
		case m.Kind == KindICE:
			c.exec(func() { c.remoteICE(env.FromDevice, m.ICE) })
		default:
			c.exec(func() { c.remoteHangup(env.FromDevice, m.Hangup, m.HangupDevice, "signalling") })
		}
	case KindAnswer, KindBusy:
		// Only an outgoing call takes them (SD60).
		c := e.calls[m.CallID]
		switch {
		case c == nil:
			log.Info().Msg("signal " + m.Kind.String() + " ignored: no outgoing call with this id")
		case !c.outgoing:
			log.Info().Msg("signal " + m.Kind.String() + " ignored: this call is incoming")
		case c.peer.ACI != env.From.ACI:
			log.Warn().Stringer("kind", m.Kind).Msg("signal message from another account for a call ignored")
		case m.Kind == KindAnswer:
			c.exec(func() { c.remoteAnswer(env.FromDevice, env.From.Identity, m.Opaque) })
		default:
			c.exec(func() { c.remoteBusy(env.FromDevice) })
		}
	default:
		log.Debug().Stringer("kind", m.Kind).Int("len", len(m.Opaque)).Msg("signal message ignored")
	}
}

func (e *Endpoint) offer(log zerolog.Logger, r received, m Message) {
	env := r.env
	ignore := func(why string) { log.Info().Str("why", why).Dur("age", env.Age).Msg("signal offer ignored") }
	switch {
	case env.Age > e.cfg.timers.offerMaxAge:
		// rr/core/call_manager.rs:338-345
		ignore("too old")
		return
	case env.ToPNI:
		// Desktop ignores a PNI offer only from a message-request conversation
		// (dt/ts/services/calling.preload.ts:3399-3408) and rings for an accepted one;
		// pkg/sig knows no conversation state and ignores them all. Warn: a test call
		// routed to the PNI must not look like an interop failure.
		log.Warn().Str("why", "to our PNI").Dur("age", env.Age).Msg("signal offer ignored")
		return
	}
	remote, err := ParseOffer(m.Opaque)
	if err != nil {
		log.Warn().Err(err).Msg("signal offer ignored: unparsable")
		return
	}
	// Glare and ReCall against our own calls to this account, before the repeat check so
	// that equal ids reach it (SD62).
	if !e.glare(m, env, ignore) {
		return
	}
	if e.calls[m.CallID] != nil {
		log.Debug().Msg("signal offer repeated")
		return
	}
	var replay []pendingMsg
	if p := e.pending[m.CallID]; p != nil {
		delete(e.pending, m.CallID)
		if p.from == env.From.ACI {
			for _, pm := range p.msgs {
				if pm.m.Kind == KindHangup {
					ignore("after its hangup")
					return
				}
			}
			replay = p.msgs
		}
	}
	// The same device calling again with a new id: its old call is over (ReCall). An
	// outgoing call's ReCall is glare's.
	for _, c := range e.calls {
		if !c.outgoing && c.peer.ACI == env.From.ACI && c.PeerDevice() == env.FromDevice {
			c.replace()
		}
	}
	// Each call has its own Config: its Proceed reads the servers later, on its own
	// goroutine, and a SetICEServers meanwhile must not change them.
	cfg := e.cfg
	e.mu.Lock()
	cfg.ICEServers = e.servers
	e.mu.Unlock()
	c := newCall(&cfg, cfg.newConn, env, m, remote, e.callEnded)
	e.calls[m.CallID] = c
	log.Info().Bool("video", m.Video).Int64("age_ms", env.Age.Milliseconds()).Object("v4", remote).
		Msg("signal offer received")
	for _, pm := range replay {
		device, pm := pm.device, pm.m
		c.exec(func() { c.remoteICE(device, pm.ICE) })
	}
	e.mu.Lock()
	f := e.onIncoming
	e.mu.Unlock()
	if f != nil {
		f(c)
	}
}

// glare applies RingRTC's tie-break to an offer from the account of one of our outgoing
// calls (rr/core/call_manager.rs:1601-1661, :2222-2280; SD62); false = the offer is
// dropped. Before that call's accept: a higher id of ours drops the offer, a lower one
// ends ours (NORMAL) and reports the offer, an equal one ends ours and drops the offer
// (RingRTC also answers it Busy; we never send Busy). The check here only hints: glare
// re-checks on the call's goroutine, so a race can drop an offer but never end an
// accepted call. After the accept: an offer from the winning device replaces our call
// (ReCall, silent); one from another device leaves it alone.
func (e *Endpoint) glare(m Message, env Envelope, ignore func(why string)) bool {
	device := env.FromDevice
	for _, c := range e.calls {
		if !c.outgoing || c.peer.ACI != env.From.ACI {
			continue
		}
		select {
		case <-c.stopped:
			continue // ended, in its cleanup: no glare with a call that is over
		case <-c.accepted:
			if c.id != m.CallID {
				c.exec(func() { c.recall(device) })
			}
			continue
		default:
		}
		switch {
		case c.id > m.CallID:
			ignore("glare, ours wins")
			return false
		case c.id == m.CallID:
			c.exec(func() { c.glare(device) })
			ignore("glare, same id")
			return false
		default:
			c.exec(func() { c.glare(device) })
		}
	}
	return true
}

// keep stores an ICE update or hangup that came before its offer, bounded.
func (e *Endpoint) keep(log zerolog.Logger, env Envelope, m Message, at time.Time) {
	p := e.pending[m.CallID]
	if p == nil {
		if len(e.pending) >= pendingCalls {
			var oldest CallID
			for id, q := range e.pending {
				if p == nil || q.first.Before(p.first) {
					oldest, p = id, q
				}
			}
			delete(e.pending, oldest)
		}
		p = &pending{from: env.From.ACI, first: at}
		e.pending[m.CallID] = p
	}
	if p.from != env.From.ACI {
		log.Warn().Stringer("kind", m.Kind).Msg("signal message from another account for a pending call ignored")
		return
	}
	if len(p.msgs) >= pendingPerCall {
		p.msgs = p.msgs[1:]
	}
	p.msgs = append(p.msgs, pendingMsg{device: env.FromDevice, m: m})
	log.Debug().Stringer("kind", m.Kind).Int("pending", len(p.msgs)).Msg("signal message kept until its offer")
}

func (e *Endpoint) expire(now time.Time) {
	for id, p := range e.pending {
		if now.Sub(p.first) > e.cfg.timers.pending {
			delete(e.pending, id)
		}
	}
}
