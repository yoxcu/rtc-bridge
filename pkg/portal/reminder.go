package portal

import (
	"context"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
)

// remindGap is how long a call's further reminders get no notice.
const remindGap = time.Minute

// noticeReminder says no more than what is known of a reminder: not that someone waved, nor
// who (D79). joinable: a call from this room goes into that call (D90), else it could ring
// the whole group.
func (n Network) noticeReminder(prefix string, joinable bool) notice {
	text := n.Name + " reminds you of the call that is running in this group. "
	if joinable {
		return notice{"reminder_joinable", text + "To join it, use the call button here or send `" + prefix + " " +
			CallCommandName + "`, or use the " + n.Name + " app."}
	}
	return notice{"reminder", text + "Use the " + n.Name + " app to join it."}
}

// Reminded is told by the network's code that l's account was asked to join the running call
// callID of the group peer, without a ring: the bot says so in the group's room, if group
// calls that others start ring there (groupOfferRefusal) and calls are on, once per call and
// remindGap. joinable is noticeReminder's. Not while a call of ours is in the room. It does not wait for any of it.
func (h *Hub) Reminded(l *Login, callID, peer string, joinable bool) {
	log := h.log.With().Str("call_id", callID).Str("peer_jid", l.sess.LogPeer(l.ctx, peer)).
		Bool("joinable", joinable).Logger()
	go func() {
		defer guard.Recover(log, nil)
		ctx, cancel := context.WithTimeout(l.ctx, requestTimeout)
		defer cancel()
		room, why := h.reminderRoom(ctx, l, callID, peer)
		if why != "" {
			log.Info().Str("why", why).Msg("group call reminder: no notice")
			return
		}
		log.Info().Stringer("room_id", room.ID).Msg("group call reminder: posting a notice")
		h.botNotice(ctx, room.ID, h.net.noticeReminder(h.d.CommandPrefix, joinable), log)
	}()
}

// reminderRoom is where Reminded's notice goes, and takes the call's turn for it; or why
// there is none.
func (h *Hub) reminderRoom(ctx context.Context, l *login, callID, peer string) (room *Room, why string) {
	room, err := h.d.Resolver.Inbound(ctx, l.login, peer)
	if err != nil {
		return nil, err.Error()
	}
	if !room.Group {
		return nil, "not a group's room"
	}
	if why := h.groupOfferRefusal(*room); why != "" {
		return nil, why
	}
	switch s, err := h.setting(ctx, room.Owner); {
	case err != nil:
		return nil, err.Error()
	case s == settingOff:
		return nil, "calls are off for this account"
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for k, at := range h.reminds {
		if now.Sub(at) >= remindGap {
			delete(h.reminds, k)
		}
	}
	key := bridgedKey{l.login, callID}
	if rs := h.rooms[room.ID]; rs != nil && rs.call != nil {
		return nil, "the portal has a call"
	}
	if _, ok := h.reminds[key]; ok {
		return nil, "this call had a notice less than a minute ago"
	}
	h.reminds[key] = now
	return room, ""
}
