package portal

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// OnEvent handles one Matrix event of the EventTypes, from every room the appservice
// sees. It never waits for the network (an outgoing call's trigger costs one Resolver
// lookup, a cached read, and one read of the owner's call setting, a kv_store row in the
// bridge DB), so the transaction's next event is not held up, and it never
// changes evt, which bridgev2's own handlers share. Only a call.member that may start a
// call and a legacy m.call.invite (to find the ghost that rejects it) reach the Resolver;
// the other types are looked up in the rooms with a call or a pending decline.
func (h *Hub) OnEvent(ctx context.Context, evt *event.Event) {
	if h == nil {
		return
	}
	switch t := evt.Type.Type; {
	case t == rtc.CallMemberType && evt.StateKey != nil:
		h.onCallMember(ctx, evt)
	case t == rtc.NotificationType && evt.StateKey == nil:
		h.onNotification(ctx, evt)
	case t == event.CallInvite.Type && evt.StateKey == nil:
		h.onLegacyInvite(ctx, evt)
	case t == StickyMemberType:
		h.onSticky(evt)
	case bridge.Routed(evt):
		h.mu.Lock()
		h.forward(evt)
		h.mu.Unlock()
	}
}

// forward hands evt to the room's call, if it has one, without blocking. h.mu must be
// held.
func (h *Hub) forward(evt *event.Event) {
	rs := h.rooms[evt.RoomID]
	if rs == nil || rs.call == nil {
		return
	}
	select {
	case rs.call.events <- evt:
	default:
		h.log.Warn().Stringer("room_id", evt.RoomID).Str("type", evt.Type.Type).Stringer("event_id", evt.ID).
			Msg("the call is not taking room events; one was dropped")
	}
}

// onCallMember forwards a call membership to the room's call and starts an outgoing call
// when it is the trigger: all of
//  1. it is an active membership whose state key was inactive or unknown before, and
//     not older than the newest event seen for that key (one entry per state key ever
//     seen, so a replay never turns a key active);
//  2. it is from the portal's login user (checked after the Resolver lookup);
//  3. it is at most triggerMaxAge old and newer than the hub (no replay dials);
//  4. the room has no call (else a second device of yours just joins it), and no ring
//     of ours there (an incoming call's, `!wa call`'s) may still be answered, nor a call
//     that ended with your connection lost be rejoined (checked by trigger: Element X's
//     answer to a ring that ended meanwhile, or a client that is back too late, must not
//     call the contact back);
//  5. and 6. are checked by trigger: the owner's call setting is not off, the login is
//     connected, and its gate admits.
//
// A group portal's membership calls the group for its portal's users (D65, D83), under the
// same conditions and two more, as a call that nobody meant rings every member: it is no
// renewal of one the hub does not know, after a restart (rtc.ResentMember), and its ring
// notification comes, which your client's own rejoin lacks (awaitPress). A user without group
// calls gets nothing, as before M8.
func (h *Hub) onCallMember(ctx context.Context, evt *event.Event) {
	now := time.Now()
	key := *evt.StateKey
	isActive := rtc.ActiveMember(evt, now)
	h.mu.Lock()
	keys := h.members[evt.RoomID]
	if keys == nil {
		keys = map[string]seenMember{}
		h.members[evt.RoomID] = keys
	}
	old, known := keys[key]
	// An event older than the newest seen for its key (a replay) changes nothing.
	stale := known && evt.Timestamp < old.ts
	rs := h.rooms[evt.RoomID]
	inCall := rs != nil && rs.call != nil
	late := h.late[evt.RoomID]
	// The membership of a lost client stays until its delayed leave: a press may come before.
	mayPress := late.rejoin && late.open(now) && !rtc.ResentMember(evt)
	if !stale {
		m := seenMember{active: isActive, ts: evt.Timestamp, sender: evt.Sender, at: now}
		switch {
		case isActive:
			m.left = old.left
		case known && !old.active:
			m.left = old.left
		case !inCall:
			m.left = now
		}
		keys[key] = m
		if !isActive && rs != nil && rs.pending != nil && rs.pending.stopWait != nil && rs.pending.key == key {
			h.endPending(rs.pending) // hung up before the ring notification: nobody is called
		}
	}
	h.forward(evt)
	h.mu.Unlock()

	if !isActive || evt.Sender == h.d.Bot {
		return
	}
	log := h.log.With().Stringer("room_id", evt.RoomID).Str("sender", logid.Mask(string(evt.Sender))).
		Stringer("event_id", evt.ID).Logger()
	sent := time.UnixMilli(evt.Timestamp)
	// In whole milliseconds, the resolution of evt.Timestamp: a membership sent in the
	// hub's first millisecond is new, not a replay.
	if age := now.Sub(sent); stale || age > h.t.triggerMaxAge || evt.Timestamp < h.start.UnixMilli() {
		log.Info().Float64("age_s", age.Seconds()).Bool("older_than_seen", stale).
			Msg("ignoring an old call membership (a replay?): not calling")
		return
	}
	if old.active && !mayPress {
		return // a refresh
	}
	if inCall {
		log.Debug().Msg("call membership in a room with a call: joins it")
		return
	}
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	room, login, err := h.d.Resolver.Outbound(rctx, evt.RoomID, evt.Sender)
	cancel()
	renewed := rtc.ResentMember(evt)
	switch {
	case errors.Is(err, ErrSharedPortal) && !renewed && h.cfg.groupCalls(evt.Sender):
		log.Info().Str("why", replyShared.kind).Msg("call membership in a group portal: not calling")
		go h.botNotice(context.WithoutCancel(ctx), evt.RoomID, replyShared, log)
		return
	case errors.Is(err, ErrSharedPortal), errors.Is(err, ErrNoLogin):
		log.Debug().Err(err).Msg("call membership in a group portal not bridged for its sender: not calling")
		return
	case err != nil:
		log.Warn().Err(err).Msg("looking up the portal failed: not calling")
		return
	case room == nil:
		return // not a portal
	case evt.Sender != room.Owner:
		log.Debug().Msg("call membership from someone other than the login's user: not calling")
		return
	case old.active && !room.Group:
		return // a refresh: nothing tells a press there
	case room.Group && renewed:
		log.Info().Msg("a renewed call membership in a group portal, from before the bridge's start: not calling")
		return
	case room.Group && !h.cfg.groupCalls(room.Owner):
		log.Debug().Msg("call membership in a group portal without group calls: not calling")
		return
	}
	// ctx, not rctx: that one is cancelled (setting bounds its own read).
	s, err := h.setting(ctx, room.Owner)
	if err != nil {
		log.Warn().Err(err).Msg("reading the call setting failed: not calling")
	}
	// A failed read is a refusal like the others: Element's ring is declined and the owner
	// gets the bot's notice.
	h.trigger(ctx, evt, *room, login, s, err)
}

// noticeGroupCallEnded is noticeCallEnded in a group portal: nobody answered the last call's
// ring (LateAnswerWindow; for the button and the command), or your connection was lost in it
// (LateRejoinWindow; for the command alone, whose ring your client's rejoin would answer). It does not say that the call ended: it may go on without you (D76).
func (n Network) noticeGroupCallEnded(prefix string, lost bool) notice {
	kind := n.noticeCallEnded().kind
	if lost {
		return notice{kind, "Your connection was lost in the last " + n.Name + " call here, and Element may still rejoin by itself. " +
			"To call this " + n.Name + " group now, leave the Element call and press Element's call button. `" + prefix + " " +
			CallCommandName + "` works again in a minute."}
	}
	return notice{kind, "This " + n.Name + " call no longer rings here. Wait a few seconds before you call again. " +
		n.groupCallHow(prefix)}
}

// noticeRejoined refuses a membership in a group portal that came without a ring
// notification: your client is back by itself, or it never sends one (awaitPress, D83).
func (n Network) noticeRejoined(prefix string) notice {
	return notice{"rejoined", "Nobody was called: your client joined this room's Element call without ringing, as " +
		"Element does when it rejoins by itself. " +
		n.groupCallHow(prefix)}
}

// onNotification fills in a pending decline: the ring notification from the room's
// owner that relates to the trigger's call.member. Declines requested before it arrived
// go out now, and a group's call is placed (awaitPress). The room's call gets every one: its
// own ring tells it which joins came after (bridge.CallOptions.RingFirst).
func (h *Hub) onNotification(ctx context.Context, evt *event.Event) {
	member := rtc.NotifiedMember(evt)
	if member == "" {
		return
	}
	h.mu.Lock()
	h.forward(evt)
	rs := h.rooms[evt.RoomID]
	if rs == nil || rs.pending == nil || rs.pending.trigger != member || rs.pending.owner != evt.Sender {
		h.mu.Unlock()
		return
	}
	p := rs.pending
	if p.notification == "" {
		close(p.notified)
	}
	p.notification = evt.ID
	users := p.decliners
	if len(users) > 0 {
		h.endPending(p)
	}
	h.mu.Unlock()
	h.log.Debug().Stringer("room_id", evt.RoomID).Stringer("event_id", evt.ID).Int("declines", len(users)).
		Msg("the trigger's ring notification arrived")
	if len(users) > 0 {
		go h.sendDeclines(context.WithoutCancel(ctx), evt.RoomID, evt.ID, users)
	}
}

// onLegacyInvite answers a legacy VoIP invite in a DM portal with a reject from the ghost:
// Element offers it only in rooms with two members, other clients may send it anyway. A
// group portal has no ghost to reject as (m8-plan D45): the invite is left alone.
func (h *Hub) onLegacyInvite(ctx context.Context, evt *event.Event) {
	if evt.Sender == h.d.Bot {
		return
	}
	go func() {
		defer guard.Recover(h.log, nil)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
		defer cancel()
		room, _, err := h.d.Resolver.Outbound(ctx, evt.RoomID, evt.Sender)
		if err != nil || room == nil || room.Group || evt.Sender == room.Ghost {
			return
		}
		log := h.log.With().Stringer("room_id", evt.RoomID).Str("sender", logid.Mask(string(evt.Sender))).Logger()
		cli, err := h.callClient(ctx, room.Ghost, h.net.GhostDevice)
		if err == nil {
			err = rtc.RejectLegacyInvite(ctx, cli, evt)
		}
		if err != nil {
			log.Warn().Err(logid.MaskError(err)).Msg("rejecting a legacy call invite failed")
			return
		}
		log.Info().Msg("legacy call invite (m.call.invite) in a portal: rejected; calls use Element Call")
	}()
}

// onSticky warns once per room about Element Call's Matrix 2.0 membership, which is not
// a trigger: so that a future Element Call does not stop outgoing calls silently.
func (h *Hub) onSticky(evt *event.Event) {
	h.mu.Lock()
	warned := h.sticky[evt.RoomID]
	h.sticky[evt.RoomID] = true
	h.mu.Unlock()
	if !warned {
		h.log.Warn().Stringer("room_id", evt.RoomID).Str("sender", logid.Mask(string(evt.Sender))).
			Msg("Matrix 2.0 call membership (org.matrix.msc4143.rtc.member) not supported: no call started")
	}
}

// pending is an outgoing call trigger's pending decline: the ring notification Element
// Call sends after its call.member, which is what a decline must name, and the users
// whose declines wait for it.
type pending struct {
	room         id.RoomID
	trigger      id.EventID // the trigger's call.member
	key          string     // and its state key
	owner        id.UserID
	notification id.EventID    // "" until it arrives
	notified     chan struct{} // closed once it did
	decliners    []id.UserID   // requested before the notification
	timer        *time.Timer   // ends the record pendingWait after a request
	// stopWait ends awaitPress's wait for the notification in a group portal; nil otherwise and
	// once that is over. Guarded by Hub.mu.
	stopWait context.CancelFunc
}

// requestDecline declines p's notification as users: now if it is known (waiting for
// the requests if wait), else once it arrives, or not at all if it has not come
// pendingWait after the request (Element Call then never rang). A record replaced by a
// newer trigger declines nothing.
func (h *Hub) requestDecline(ctx context.Context, p *pending, wait bool, users ...id.UserID) {
	h.mu.Lock()
	if rs := h.rooms[p.room]; rs == nil || rs.pending != p {
		h.mu.Unlock()
		return
	}
	notification := p.notification
	if notification == "" {
		p.decliners = append(p.decliners, users...)
		if p.timer == nil {
			p.timer = time.AfterFunc(h.t.pendingWait, func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if rs := h.rooms[p.room]; rs != nil && rs.pending == p {
					h.log.Debug().Stringer("room_id", p.room).Msg("no ring notification came: nothing to decline")
					h.endPending(p)
				}
			})
		}
		h.mu.Unlock()
		return
	}
	h.endPending(p)
	h.mu.Unlock()
	if wait {
		h.sendDeclines(ctx, p.room, notification, users)
	} else {
		go h.sendDeclines(context.WithoutCancel(ctx), p.room, notification, users)
	}
}

// endPending ends p if it is still its room's record. h.mu must be held.
func (h *Hub) endPending(p *pending) {
	if p.timer != nil {
		p.timer.Stop()
	}
	if p.stopWait != nil {
		p.stopWait()
	}
	if rs := h.rooms[p.room]; rs != nil && rs.pending == p {
		rs.pending = nil
		h.tidy(p.room)
	}
}

// sendDeclines declines notification as each of users, in order.
func (h *Hub) sendDeclines(ctx context.Context, room id.RoomID, notification id.EventID, users []id.UserID) {
	defer guard.Recover(h.log, nil)
	for _, user := range users {
		log := h.log.With().Stringer("room_id", room).Str("user", logid.Mask(string(user))).Stringer("notification", notification).Logger()
		dctx, cancel := context.WithTimeout(ctx, requestTimeout)
		err := rtc.Decline(dctx, h.d.NewClient(user), room, notification)
		cancel()
		if err != nil {
			log.Warn().Err(logid.MaskError(err)).Msg("declining the ring notification failed")
			continue
		}
		log.Info().Msg("declined the ring notification")
	}
}
