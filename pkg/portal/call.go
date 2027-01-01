package portal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// Offer is an incoming call as the network's code hands it to Hub.Offer.
type Offer struct {
	CallID string
	Peer   string // where it rings, as Resolver.Inbound and Session take it: the caller, or the group of a group call (D76)
	Video  bool   // a video call (m6-plan D12: rings as one unless the owner's setting limits it, D21)
	At     time.Time
	// NewLeg wires the call; it runs once, before anything answers, and only for a call
	// that is bridged. If it panics the call is not bridged, and the panic goes on to Offer's
	// caller, who ends the call. A group call's leg may be a LocalEnder.
	NewLeg func(log zerolog.Logger) bridge.InboundLeg
}

// LocalEnder is an InboundLeg that can end its call on our side only, for a network that
// may offer a group call again after we stopped ringing for it.
type LocalEnder interface {
	// EndLocally drops the call here without a word to the far side, unless it is answered.
	EndLocally(reason string) bool
}

// Offer decides an incoming call of l synchronously, so before the bridge's own handler
// posts its notice for the same event: a bridged call is recorded for Bridged before this
// returns. Not bridged: no portal, a group call that groupOfferRefusal refuses, the owner's
// call setting off (or unreadable), a refusing gate (busy, the startup sweep), a detached
// login, or ctx done. A call may be offered again after we stopped ringing: if that offer is
// not bridged, also because our side of the first ring is still ending, the call is
// forgotten, so it gets the notice. It reads the bridge DB: ctx bounds the whole decision,
// and once it is done the call is not bridged any more, so a caller that waits a little
// longer than ctx has the final answer. Not for a nil Hub: it has no Login.
func (h *Hub) Offer(ctx context.Context, l *Login, o Offer) {
	log := h.log.With().Str("direction", "inbound").Str("call_id", o.CallID).
		Str("peer_jid", l.sess.LogPeer(l.ctx, o.Peer)).Logger()
	before := h.forgetBridged(l.login, o.CallID)
	if l.ctx.Err() != nil { // saves the lookup; the check under h.mu below decides
		log.Info().Msg("offer on a detached login: not bridged")
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(l.ctx, cancel)()
	rctx, rcancel := context.WithTimeout(ctx, requestTimeout)
	room, err := h.d.Resolver.Inbound(rctx, l.login, o.Peer)
	rcancel()
	switch {
	case errors.Is(err, ErrNoPortal), errors.Is(err, ErrSharedPortal), errors.Is(err, ErrNoLogin):
		log.Info().Str("why", err.Error()).Msg(notBridged)
		return
	case err != nil:
		log.Warn().Err(err).Msg("looking up the portal failed: not bridged")
		return
	}
	log = log.With().Stringer("room_id", room.ID).Logger()
	if why := h.groupOfferRefusal(*room); why != "" {
		log.Info().Str("why", why).Msg(notBridged)
		return
	}
	// Not the lookup's rctx: that one is cancelled (setting bounds its own read).
	s, err := h.setting(ctx, room.Owner)
	if err != nil {
		log.Warn().Err(err).Msg("reading the call setting failed: not bridged")
		return
	}
	h.mu.Lock()
	why := ""
	if h.logins[l.key] != l {
		// Detached during the lookup: Detach removes the generation under h.mu before it
		// waits for l.wg, so a call admitted here would escape that wait.
		why = "the login was detached"
	} else if ctx.Err() != nil {
		why = "the decision took too long"
	} else if s == settingOff {
		// Before markBridged: Bridged stays false, so the bridge posts its own notice.
		why = "calls are off for this account"
	} else if l.sweeping {
		why = "cleaning up after a restart"
	} else if ok, w := l.gate.Admit(); !ok {
		why = w
	} else if rs := h.rooms[room.ID]; rs != nil && rs.call != nil {
		l.gate.Release()
		why = "the portal has a call"
	}
	if why != "" {
		h.mu.Unlock()
		log.Info().Str("why", why).Msg(notBridged)
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	h.room(room.ID).call = c
	h.markBridged(l.login, c, o.CallID, before)
	l.wg.Add(1)
	h.mu.Unlock()
	video, people := h.videoModes(*room, s.limit(bridge.IncomingVideo(o.Video)))
	if room.Group {
		log = log.With().Stringer("people_video_mode", people).Logger()
	}
	log.Info().Time("offered_at", o.At).Bool("video", o.Video).Stringer("setting", s).
		Msg("incoming call: bridging it into the portal")
	var leg bridge.InboundLeg
	defer func() {
		if leg != nil {
			return
		}
		h.mu.Lock()
		delete(h.bridged, bridgedKey{l.login, o.CallID})
		h.mu.Unlock()
		h.callOver(l, *room, c, nil, lateJoin{})
		l.wg.Done()
	}()
	leg = o.NewLeg(log)
	h.setRinger(c, leg)
	go h.runInbound(l, *room, c, leg, video, people, log)
}

// notBridged is the log line of an offer that the hub leaves to the phones.
const notBridged = "not bridged; it keeps ringing on the phones"

// groupOfferRefusal is why a group call that someone else started does not ring in room
// (D76), "" if nothing here speaks against it, or room is a DM portal. A call offered as a
// group call has two or more other members, so it needs D65's multi as well. One started as a
// video call is bridged as one or, as videoModes has it, as a voice call (D84).
func (h *Hub) groupOfferRefusal(room Room) string {
	switch {
	case !room.Group:
		return ""
	case !h.cfg.groupCalls(room.Owner):
		return "group calls are not switched on for this account"
	case !h.cfg.GroupCalls.Multi:
		return "calls to groups with more than one other member are not switched on"
	}
	return ""
}

// runInbound runs an admitted incoming call as the room's identity. In a group portal only
// a join after the ring is the answer (portalRoom.mayRing, RingFirst), and a call we stop
// ringing for is dropped at once (LocalEnder): it may be offered again, and that is a new
// ring. A contact's call is left to the network's code until the far side ends it (D7).
// video and people are videoModes'. A panic outside the core, which guards its own run,
// frees the login and the room; the far side is left to ring on.
func (h *Hub) runInbound(l *login, room Room, c *activeCall, leg bridge.InboundLeg, video, people bridge.VideoMode,
	log zerolog.Logger) {
	defer guard.Recover(log, nil)
	defer l.wg.Done()
	pr := &portalRoom{h: h, l: l, room: room, people: people, log: log, record: c.record}
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, nil, h.belongsUntil(out)) }()
	defer pr.unmarkCall()
	o := h.callOptions(room.label(l.ctx, l.sess), video, log)
	o.RingFirst = room.Group
	o.BeforeLeave = func(out bridge.Outcome) bool {
		if !out.Answered.IsZero() {
			return h.keepCall(pr, video, out)
		}
		h.mu.Lock()
		h.endBridged(c)
		h.mu.Unlock()
		if room.Group {
			if e, ok := leg.(LocalEnder); ok {
				e.EndLocally("no longer offered here")
			}
		}
		return false
	}
	out = bridge.RunInbound(l.ctx, leg, pr, c.events, o)
}

// callOptions are the core's options of a call in either direction.
func (h *Hub) callOptions(peer string, video bridge.VideoMode, log zerolog.Logger) bridge.CallOptions {
	return bridge.CallOptions{Network: h.net.Network, Peer: peer, NoStartNotice: true, RingTimeout: h.t.ring, Hold: h.t.hold,
		NoHoldPause: !h.cfg.HoldPauseMedia, Video: video, Log: log}
}

// belongsUntil is until when a new membership of yours may still belong to the call that
// ended with out, and must not start another. Your connection was lost when it ended:
// your client may rejoin by itself, for LateRejoinWindow (D75). Its ring (an incoming
// call's, or `!wa call`'s, m7-plan D42) went out and nobody joined: your client may still
// send its answer, for LateAnswerWindow after the call ended or the ring expired,
// whichever came first. Zero otherwise, also for a call that never rang.
func (h *Hub) belongsUntil(out bridge.Outcome) lateJoin {
	now := time.Now()
	if !out.Lost.IsZero() {
		return lateJoin{until: now.Add(h.t.lateRejoin), rejoin: true}
	}
	if out.Rang.IsZero() || !out.FirstJoin.IsZero() {
		return lateJoin{}
	}
	if expired := out.Rang.Add(h.t.ring); expired.Before(now) {
		now = expired
	}
	return lateJoin{until: now.Add(h.t.lateAnswer)}
}

// outboundRefusal is why an outgoing call in room on l (nil: the login is not attached),
// with the owner's call setting s (settingErr: unreadable), is refused: callRefusal's
// reasons, or its gate is closed. None (a zero kind) means the gate admitted the call.
// h.mu must be held. The trigger and `!wa call` share it (D42); each checks first that
// the room has no call.
func (h *Hub) outboundRefusal(room Room, l *login, s callSetting, settingErr error, press bool) notice {
	if n := h.callRefusal(room, l, s, settingErr, press); n.kind != "" {
		return n
	}
	if ok, _ := l.gate.Admit(); !ok {
		return h.net.noticeBusy()
	}
	return notice{}
}

// callRefusal is outboundRefusal without the gate: a late answer or rejoin to the last call
// (condition 4), the setting could not be read or is off, the login is not connected or
// sweeps. h.mu must be held. `!wa call` in a group portal checks it before it asks
// the network for the roster (m8-plan D51), and outboundRefusal again at the admission.
// press: awaitPress tells the call from your client's own rejoin, which then refuses nothing.
func (h *Hub) callRefusal(room Room, l *login, s callSetting, settingErr error, press bool) notice {
	late := h.late[room.ID]
	belongs := late.open(time.Now()) && !(press && late.rejoin)
	switch {
	case belongs && room.Group:
		return h.net.noticeGroupCallEnded(h.d.CommandPrefix, late.rejoin)
	case belongs:
		return h.net.noticeCallEnded()
	case settingErr != nil:
		return h.net.noticeSettingUnreadable()
	case s == settingOff:
		return h.net.noticeCallsOff(h.d.CommandPrefix)
	case l == nil || !l.sess.Connected():
		return h.net.noticeNotConnected()
	case l.sweeping:
		return h.net.noticeSweeping()
	}
	return notice{}
}

// trigger starts an outgoing call for a trigger membership (conditions 1-4 hold, see
// onCallMember) with the owner's call setting s, or refuses it with the bot's notice
// (outboundRefusal; settingErr: the setting could not be read). Either way it opens the
// room's pending decline, before the next event: Element Call sends its ring
// notification right after the membership. In a group portal the call waits for that
// notification, and only then asks the gate (awaitPress); a membership that comes meanwhile
// is another device of yours, which joins the first one: that one's leave ends the wait.
func (h *Hub) trigger(ctx context.Context, evt *event.Event, room Room, login LoginKey, s callSetting,
	settingErr error) {
	log := h.log.With().Str("direction", "outbound").Str("start", "membership").Stringer("room_id", room.ID).
		Stringer("trigger", evt.ID).Logger()
	h.mu.Lock()
	rs := h.room(room.ID)
	if rs.call != nil || rs.pending != nil && rs.pending.stopWait != nil {
		h.mu.Unlock()
		return
	}
	l := h.current[login]
	var refusal notice
	if room.Group {
		refusal = h.callRefusal(room, l, s, settingErr, true)
	} else {
		refusal = h.outboundRefusal(room, l, s, settingErr, false)
	}
	if rs.pending != nil {
		h.endPending(rs.pending)
		rs = h.room(room.ID)
	}
	p := &pending{room: room.ID, trigger: evt.ID, key: *evt.StateKey, owner: room.Owner,
		notified: make(chan struct{})}
	rs.pending = p
	if refusal.kind != "" {
		h.mu.Unlock()
		if l != nil {
			log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, room.Peer)).Logger()
		}
		h.refuseTrigger(ctx, room, p, refusal, log)
		return
	}
	l.wg.Add(1)
	if room.Group {
		wctx, stop := context.WithCancel(l.ctx)
		p.stopWait = stop
		runs := h.kept[room.ID] != nil
		h.mu.Unlock()
		log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, room.Peer)).Logger()
		go h.awaitPress(wctx, l, room, p, runs, s, log)
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	rs.call = c
	h.mu.Unlock()
	log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, room.Peer)).Logger()
	video, people := h.videoModes(room, s.limit(bridge.OutgoingVideo(rtc.MemberIntent(evt)))) // D32: Element's button decides
	log.Info().Stringer("setting", s).Stringer("video_mode", video).
		Msg("outbound trigger: calling the contact on " + h.net.Name)
	go h.runOutbound(l, room, c, p, nil, video, people, log)
}

// awaitPress calls the group of p's trigger once its ring notification comes, as a video call
// wherever `!wa call video` may, whichever button it was (D83), and refuses it if none does:
// Element Call sends one when a person starts a call in a room where nobody is in one, and
// none when it rejoins by itself after a lost connection, however long that took. Nothing
// else tells the two apart. Meanwhile it reads whom to call, off the events' goroutine, which
// may refuse it at once. Neither the room nor the login's gate is taken before the call is
// placed: a rejoin costs no other call anything. ctx ends with the wait (p.stopWait).
//
// With runs you joined a call that we keep in the room (keepCall): Element Call rings for
// nobody then, so there is no wait, and we only go into that call, never call the group anew.
func (h *Hub) awaitPress(ctx context.Context, l *login, room Room, p *pending, runs bool, s callSetting, log zerolog.Logger) {
	defer l.wg.Done()
	defer guard.Recover(log, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.endPending(p)
	})
	targets, _, refusal := h.groupTargets(ctx, room, l, p.key, log)
	if refusal.kind == "" && !runs {
		select {
		case <-p.notified:
		case <-ctx.Done():
		case <-time.After(h.t.pendingWait):
			refusal = h.net.noticeRejoined(h.d.CommandPrefix)
		}
	}
	h.mu.Lock()
	if ctx.Err() != nil { // you left, or the login was detached
		h.endPending(p)
		h.mu.Unlock()
		return
	}
	p.stopWait()
	p.stopWait = nil
	rs := h.room(room.ID)
	switch {
	case refusal.kind != "":
	case rs.call != nil: // one that came in meanwhile
		refusal = h.net.noticeBusy()
	default:
		refusal = h.outboundRefusal(room, l, s, nil, true)
	}
	if refusal.kind != "" {
		h.mu.Unlock()
		h.refuseTrigger(l.ctx, room, p, refusal, log)
		return
	}
	if runs && p.notification == "" { // with one, your client saw no call: a press
		targets = nil
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	rs.call = c
	l.wg.Add(1)
	h.mu.Unlock()
	video, people := h.videoModes(room, s.limit(bridge.OutgoingVideo(rtc.IntentVideo)))
	log = log.With().Stringer("people_video_mode", people).Int("members", len(targets)).
		Bool("only_running", runs && targets == nil).Logger()
	log.Info().Stringer("setting", s).Stringer("video_mode", video).
		Msg("outbound trigger: calling the group on " + h.net.Name)
	go h.runOutbound(l, room, c, p, targets, video, people, log)
}

// refuseTrigger answers p's trigger with refusal: Element's ring is declined for the bot and
// the room's identity, and the bot says why.
func (h *Hub) refuseTrigger(ctx context.Context, room Room, p *pending, refusal notice, log zerolog.Logger) {
	log.Info().Str("why", refusal.kind).Msg("outbound trigger refused: declining for the bot and the ghost")
	users := []id.UserID{h.d.Bot}
	if ident, _ := h.identity(room); ident != h.d.Bot {
		users = append(users, ident)
	}
	h.requestDecline(ctx, p, false, users...)
	go h.botNotice(context.WithoutCancel(ctx), room.ID, refusal, log)
}

// runOutbound runs an admitted outgoing call as the room's identity (the ghost; the bot in
// a group portal). p is the pending decline of the trigger that started it: Element rang,
// so the ghost does not (NoRing), and with the ring-recipient workaround the bot pulses at
// the accept and declines at an unanswered end. Without one (`!wa call`, D42) nobody rang:
// the identity rings the room, the first human to join (in a group portal: the owner,
// m8-plan D46) is the answer, and an unanswered ring opens the late-answer window. In a
// group portal the answer dials targets, the members groupTargets read (D51), and the
// members' tiles join with people as their mode; a trigger there needs no workaround:
// Element Call waits for nobody, and the pulse would share the bot's own membership.
func (h *Hub) runOutbound(l *login, room Room, c *activeCall, p *pending, targets []string, video, people bridge.VideoMode,
	log zerolog.Logger) {
	defer guard.Recover(log, nil)
	defer l.wg.Done()
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, p, h.belongsUntil(out)) }()
	ctx := l.ctx
	var pulses sync.WaitGroup
	pctx, stopPulse := context.WithCancel(ctx)
	defer pulses.Wait() // before the gate opens: the next call's pulse has the same state key
	defer stopPulse()
	o := h.callOptions(room.label(ctx, l.sess), video, log)
	o.NoRing = p != nil
	pr := &portalRoom{h: h, l: l, room: room, people: people, log: log}
	defer pr.unmarkCall() // before pulses.Wait, which may take the pulse's whole length
	o.BeforeLeave = func(out bridge.Outcome) bool { return h.keepCall(pr, video, out) }
	if h.cfg.RingRecipientWorkaround && p != nil && !room.Group {
		o.OnAnswered = func() {
			pulses.Go(func() { h.pulse(pctx, l, room, log) })
		}
		// (a): the bot's decline before the ghost leaves, so Element Call shows
		// "declined" whoever it rings; the ghost's too while it never joined (its join
		// would have been the answer, m5-plan §4.5).
		o.BeforeLeave = func(out bridge.Outcome) bool {
			switch out.Result {
			case bridge.Declined, bridge.Missed, bridge.Failed:
				users := []id.UserID{h.d.Bot}
				if pr.unmark == nil {
					ident, _ := h.identity(room)
					users = append(users, ident)
				}
				log.Info().Str("result", string(out.Result)).Int("declines", len(users)).
					Msg("declining the ring notification")
				h.requestDecline(context.WithoutCancel(ctx), p, true, users...)
			}
			return false
		}
	}
	dial := func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
		if room.Group {
			leg, err := l.sess.(GroupSession).DialGroup(ctx, room.Peer, targets, video, log) // groupTargets checked the session
			if err == nil {
				h.setRinger(c, leg)
			}
			return leg, err
		}
		return l.sess.Dial(ctx, room.Peer, video, func(callID string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.markBridged(l.login, c, callID, nil)
		}, log)
	}
	out = bridge.RunOutbound(ctx, dial, pr, c.events, o)
}

// callOver frees the gate and the room after a call; p, an outgoing call's pending
// decline, ends unless a decline still waits for its notification. Until late
// (belongsUntil) a trigger or `!wa call` is refused as belonging to this call.
func (h *Hub) callOver(l *login, room Room, c *activeCall, p *pending, late lateJoin) {
	h.mu.Lock()
	defer h.mu.Unlock()
	l.gate.Release()
	if rs := h.rooms[room.ID]; rs != nil && rs.call == c {
		rs.call = nil
	}
	now := time.Now()
	h.endBridged(c)
	for r, l := range h.late {
		if !l.open(now) {
			delete(h.late, r)
		}
	}
	if late.open(now) {
		h.late[room.ID] = late
	}
	if p != nil && len(p.decliners) == 0 {
		h.endPending(p)
	}
	h.tidy(room.ID)
}

// pulse is the ring-recipient workaround's (b): the bot joins the call, state only, and
// leaves pulse after the homeserver accepted the join, or at once when the call ends
// meanwhile. Element Call, when it picked the bot as the person it rings, takes the join
// as the answer and stops its 90 s auto-leave.
func (h *Hub) pulse(ctx context.Context, l *login, room Room, log zerolog.Logger) {
	log = log.With().Str("leg", "pulse").Logger()
	defer guard.Recover(log, nil)
	call, unmark, err := h.joinCall(ctx, l, room.ID, h.d.Bot, h.net.BotDevice, joinOptions{mode: bridge.VideoNone}, log)
	if err != nil {
		log.Warn().Err(err).Msg("ring recipient workaround: the bot could not join the call")
		return
	}
	defer unmark()
	log.Info().Msg("ring recipient workaround: the bot joined the call")
	select {
	case <-time.After(h.cfg.pulse()):
	case <-ctx.Done():
	}
	call.Hangup("ring recipient pulse over")
}

// portalRoom is a portal as the core's MatrixRoom: the room's identity (Hub.identity)
// posts the notices and joins the call.
type portalRoom struct {
	h      *Hub
	l      *login
	room   Room
	people bridge.VideoMode // of the tiles in a group portal
	log    zerolog.Logger
	// record is Hub.bridged's of the incoming call this is for; nil for a call from Matrix.
	record *bridgedCall
	// call is the joined call, and unmark drops the identity's sweep marker; both set once
	// JoinCall succeeded. unmarkCall runs unmark after the core hung the call up. Only the
	// call's goroutine touches them, and kept: the room keeps showing the group call (keepCall).
	call   bridge.MatrixCall
	unmark func()
	kept   bool
	// since is when the room's group call began, the created_ts of all our memberships in it:
	// JoinCall sets it, to now or to that of the kept call whose place it takes (keptCall.since).
	// Zero in a DM portal.
	since time.Time

	mu     sync.Mutex
	ghosts map[id.UserID]bool // the ghosts joinPerson has in the call, or joining it
}

var _ bridge.MatrixRoom = (*portalRoom)(nil)

// Notice posts the core's end notice (the portal's calls have no start notice). In a group
// portal it says to leave the Element call, which Element Call never does by itself there
// and which makes the next `!wa call` refuse and the call button do nothing (m8-plan D55,
// D50); not if we never joined that call, so nobody was rung there, nor if the group call goes
// on and the room keeps showing it (D91). An incoming call that is offered again does not
// repeat its last notice.
func (r *portalRoom) Notice(ctx context.Context, text string) error {
	if r.room.Group && r.unmark != nil && !r.kept {
		text += ". " + r.h.net.groupLeaveHint()
	}
	if r.record != nil && r.record.notice == text {
		return nil
	}
	user, _ := r.h.identity(r.room)
	if err := bridge.SendNotice(ctx, r.h.d.NewClient(user), r.room.ID, text); err != nil {
		return err
	}
	if r.record != nil {
		r.record.notice = text
	}
	return nil
}

// groupLeaveHint ends a group call's end notice: groupCallHow's leave step alone (the
// notice ends every call, also one you just hung up on purpose), and why: Element shows a
// call that goes on. That is true of every end, also when the group's own call runs on: while
// you are in the Element call, no call of ours joins it (mayRing, replyInElementCall). It
// names the network, as the group's members on Matrix can still join.
func (n Network) groupLeaveHint() string {
	return "If you are still in the Element call, leave it: nobody on " + n.Name + " can join it any more."
}

// JoinCall makes the portal callable first (a portal created before the fork lacks
// the power levels; a group portal also until its next info sync, m8-plan D57), then
// joins as the identity's call device for the room's callers, so a failure of either
// ends the call as failed with the identity's notice. For an incoming group call that may
// not ring now (mayRing) it does neither, so the bot does not show up in your call. It takes
// the kept call's place, if there is one.
func (r *portalRoom) JoinCall(ctx context.Context, video bridge.VideoMode) (bridge.MatrixCall, error) {
	if r.record != nil && r.room.Group {
		if err := r.mayRing(ctx); err != nil {
			return nil, err
		}
	}
	if err := r.h.ensurePowerLevels(ctx, r.room, r.log); err != nil {
		return nil, fmt.Errorf("allowing calls in the portal: %w", err)
	}
	user, device := r.h.identity(r.room)
	o := joinOptions{mode: video, callers: r.room.callers()}
	if r.room.Group {
		o.people, o.peopleVideo = r.joinPerson, r.people
	}
	k := r.h.takeKept(r.room.ID)
	switch {
	case k != nil:
		r.since = k.since
	case r.room.Group:
		r.since = time.Now()
	}
	o.since = r.since
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, user, device, o, r.log)
	if k != nil {
		if err != nil {
			r.h.endHandedOver(marker{Room: r.room.ID, User: user, Device: device}, r.log)
		}
		k.unmark()
	}
	r.call, r.unmark = call, unmark
	return call, err
}

// mayRing is nil, or the bridge.NotRung of an incoming group call: a join that is no answer
// to its ring would open your microphone to the group (D76). You are in the room's Element
// call already, or that cannot be read; or your client may rejoin it by itself: your
// connection was lost in the last call here (D75), or you left the Element call after that
// one, which looks the same whether you or your network did it. Unlike the button's, an
// answer has no ring notification that would tell it from a rejoin (awaitPress), as the bot is
// in the call before you. The core looks again right before the ring
// (bridge.CallOptions.RingFirst).
func (r *portalRoom) mayRing(ctx context.Context) error {
	now := time.Now()
	r.h.mu.Lock()
	late := r.h.late[r.room.ID]
	rejoin := late.rejoin && late.open(now) || r.h.callerLeft(r.room, now.Add(-r.h.t.lateRejoin))
	r.h.mu.Unlock()
	if rejoin {
		return notRungRejoin
	}
	switch in, _, _, err := r.h.usersInCall(ctx, r.room, "", r.log); {
	case err != nil:
		return notRungUnreadable
	case in:
		return bridge.AlreadyInCall
	}
	return nil
}

// mayRing's other reasons.
const (
	notRungRejoin bridge.NotRung = "you left this room's Element call, or lost the connection to it, less than a " +
		"minute ago, and Element may still rejoin it by itself"
	notRungUnreadable bridge.NotRung = "this room's Element call could not be read"
)

// joinPerson is a group call's bridge.PersonJoin (m8b-plan D66): person, as the leg names
// them, joins as their ghost in the room, for nobody. Only one of the call's people
// has a ghost at a time: two joins would share a state key.
func (r *portalRoom) joinPerson(ctx context.Context, person string, video bridge.VideoMode) (bridge.MatrixCall, func(), error) {
	ghost, err := r.h.d.Resolver.Member(ctx, r.l.login, r.room.ID, person)
	if err != nil {
		return nil, nil, err
	}
	log := r.log.With().Str("leg", "tile").Str("user", logid.Mask(string(ghost))).Logger()
	if !r.claim(ghost) {
		log.Warn().Msg("two people of the call have the same ghost: the second one gets no tile")
		return nil, nil, bridge.ErrNoGhost
	}
	nobody := func(id.UserID) bool { return false }
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, ghost, r.h.net.GhostDevice,
		joinOptions{mode: video, callers: nobody, since: r.since}, log)
	if err != nil {
		r.release(ghost)
		return nil, nil, err
	}
	return call, func() { unmark(); r.release(ghost) }, nil
}

// claim takes ghost for one person's tile until release; false: another one has it.
func (r *portalRoom) claim(ghost id.UserID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ghosts[ghost] {
		return false
	}
	if r.ghosts == nil {
		r.ghosts = map[id.UserID]bool{}
	}
	r.ghosts[ghost] = true
	return true
}

func (r *portalRoom) release(ghost id.UserID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ghosts, ghost)
}

// unmarkCall drops the marker of the call JoinCall joined, if it did: the core's Run has
// returned, so the call is hung up.
func (r *portalRoom) unmarkCall() {
	if r.unmark != nil {
		r.unmark()
	}
}
