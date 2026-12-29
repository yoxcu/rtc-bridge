package portal

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// Session is what a login's calls need from its network (pkg/waportal has WhatsApp's; the
// tests fake it). Peers are Room.Peer's and Offer.Peer's strings.
type Session interface {
	Connected() bool
	// Dial calls peer and returns once the offer went out. It calls offering with the call's
	// ID before the offer is sent, for Bridged, if the bridge posts notices for the events of
	// a call it placed: the far side may end the call before Dial returns.
	// Its error reaches the log and a notice in the room: it names nobody (logid.Mask).
	Dial(ctx context.Context, peer string, video bool, offering func(callID string), log zerolog.Logger) (
		bridge.OutboundLeg, error)
	Label(ctx context.Context, peer string) string   // names the contact in notices
	LogPeer(ctx context.Context, peer string) string // names the contact in logs (m5-plan §10, m8-plan D56)
}

// GroupSession is a Session that can call groups (m8-plan D51): WhatsApp's.
type GroupSession interface {
	Session
	// GroupCallTargets are the members a call to group rings, read once at the command.
	GroupCallTargets(ctx context.Context, group string) ([]string, error)
	// DialGroup calls targets, GroupCallTargets' answer for group, at the answer. Without
	// targets it only goes into the call that runs in group, and never rings anybody.
	DialGroup(ctx context.Context, group string, targets []string, video bool, log zerolog.Logger) (bridge.OutboundLeg, error)
	// GroupCallOver is closed once no call runs in group any more, whether we are in it or
	// not; nil if none is known to run now. ctx ends the watch.
	GroupCallOver(ctx context.Context, group string) <-chan struct{}
	// IsGroupCall reports whether DialGroup places a group call to targets, not a 1:1 call.
	IsGroupCall(targets []string) bool
	MaxGroupTargets() int // the most targets DialGroup can call
}

// Switched is a Session with something to start and stop as its owner's calls are switched
// on and off (Signal's; SD73).
type Switched interface {
	Session
	// SetCallsOn says whether the calls of l's owner are on: once after Attach, and after
	// every `calls` command, so possibly the same again. Until the first call they are off.
	// It must not wait for the network: Attach's caller may hold locks, and the next
	// SetCallsOn waits for this one. l is Attach's result, for Offer; its calls end with
	// Detach, after which SetCallsOn is not called again.
	SetCallsOn(l *Login, on bool)
}

// Login is an attached login, for Offer.
type Login = login

// login is one attached generation of a login: a client from LoadUserLogin until its
// Disconnect.
type login struct {
	key    any // the glue's handle of this generation
	login  LoginKey
	owner  id.UserID // the login's Matrix user, whose setting counts
	sess   Session
	gate   bridge.Gate // one call at a time per login (P6)
	ctx    context.Context
	cancel context.CancelFunc // Detach: ends all of wg
	wg     sync.WaitGroup     // the calls, the sweep and tellSwitched
	log    zerolog.Logger
	// sweeping: the startup sweep holds the gate. Guarded by Hub.mu, as is the
	// release of the gate it holds, so a refusal can say why.
	sweeping bool
	changed  chan struct{} // the owner's setting was stored anew (tellSwitched); holds one
}

// LoginLog is the logger of lk's calls. It names the login by its logid.Hash: a
// mautrix login ID names the account, WhatsApp's by its phone number (m5-plan §10).
func (h *Hub) LoginLog(lk LoginKey) zerolog.Logger {
	if h == nil {
		return zerolog.Nop()
	}
	return h.log.With().Str("login", logid.Hash(string(lk))).Logger()
}

// Attach makes sess lk's current generation, for the new client of lk, a login of owner, which must not be
// connected yet, and sweeps the memberships the previous run of this login left (in the
// background, holding the login's gate, at most SweepTimeout). key identifies the
// generation for Detach (the glue passes its client). A generation still attached under
// the same login (bridgev2 always disconnects first) is detached first. The network's
// code calls it and then hands its incoming calls to Offer. Nil on a nil Hub.
func (h *Hub) Attach(key any, lk LoginKey, owner id.UserID, sess Session) *Login {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	old := h.current[lk]
	if old == nil {
		old = h.logins[key]
	}
	h.mu.Unlock()
	if old != nil {
		old.log.Warn().Msg("attaching a login that is still attached: detaching the old generation first")
		h.detach(old)
	}
	l := &login{key: key, login: lk, owner: owner, sess: sess, log: h.LoginLog(lk), changed: make(chan struct{}, 1)}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	l.gate.Admit() // for the sweep, which releases it
	l.sweeping = true
	l.wg.Add(1)
	h.mu.Lock()
	h.logins[key], h.current[lk] = l, l
	if sess, ok := sess.(Switched); ok { // under h.mu: before a Detach waits for l.wg
		l.wg.Go(func() { h.tellSwitched(l, sess) })
	}
	h.mu.Unlock()
	go h.sweep(l)
	return l
}

// Detach ends the calls of the login generation key, for the glue's Disconnect hook:
// the call's context is cancelled, so the core hangs up the far side first, then leaves the
// Matrix call and posts the end notice. It waits at most DetachTimeout (bridgev2 gives
// the whole Disconnect 5 s); a membership whose leave is cut off is cleared by its
// delayed leave. An unknown or already detached key is a no-op.
func (h *Hub) Detach(key any) {
	if h == nil {
		return
	}
	h.mu.Lock()
	l := h.logins[key]
	h.mu.Unlock()
	if l != nil {
		h.detach(l)
	}
}

func (h *Hub) detach(l *login) {
	h.mu.Lock()
	if h.logins[l.key] == l {
		delete(h.logins, l.key)
	}
	if h.current[l.login] == l {
		delete(h.current, l.login)
	}
	h.mu.Unlock()
	l.cancel()
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
		l.log.Info().Msg("calls detached")
	case <-time.After(h.t.detach):
		l.log.Warn().Float64("after_s", h.t.detach.Seconds()).Msg("detached while a call is still ending")
	}
}

// sweep clears the call memberships the markers list, i.e. those the previous run of
// this login did not leave (killed, or restarted faster than the delayed leave fires).
// It holds the login's gate meanwhile: the device IDs are constants, so a call admitted
// now would join on the very state key being emptied. A failure costs one notice per room: a
// group call leaves up to 32 memberships in one.
func (h *Hub) sweep(l *login) {
	defer guard.Recover(l.log, nil)
	defer l.wg.Done()
	defer func() {
		h.mu.Lock()
		l.sweeping = false
		l.gate.Release()
		h.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(l.ctx, h.t.sweep)
	defer cancel()
	ms, err := h.markers(ctx, l.login)
	if err != nil {
		l.log.Warn().Err(err).Msg("reading the call memberships to sweep failed")
		return
	}
	if len(ms) == 0 {
		return
	}
	l.log.Info().Int("entries", len(ms)).Msg("sweeping call memberships left over from the last run")
	noticed := map[id.RoomID]bool{}
	for _, m := range ms {
		if ctx.Err() != nil {
			l.log.Warn().Msg("sweep cut short; the rest is swept at the next start")
			return
		}
		log := l.log.With().Stringer("room_id", m.Room).Str("user", logid.Mask(string(m.User))).Logger()
		cleared, err := h.clearMembership(ctx, m)
		err = logid.MaskError(err)
		switch {
		case err != nil && ctx.Err() != nil:
			log.Warn().Err(err).Msg("sweep cut short; the rest is swept at the next start")
			return
		case err != nil:
			log.Warn().Err(err).Msg("clearing a call membership left over from the last run failed")
			if !noticed[m.Room] {
				noticed[m.Room] = true
				h.botNotice(context.WithoutCancel(ctx), m.Room, h.net.noticeSweepFailed(err.Error()), log)
			}
		case cleared:
			log.Info().Msg("cleared a call membership left over from the last run")
		}
		h.unmark(l, m.ID)
	}
}
