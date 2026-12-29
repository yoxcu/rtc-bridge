package portal

import (
	"context"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// keptCall is the bot's membership in a group portal whose call runs on without you (D91).
type keptCall struct {
	stop   context.CancelFunc
	done   chan struct{} // closed once the bot has left, or its membership is handed over
	unmark func()        // drops the sweep marker; whoever took the membership over runs it
	since  time.Time     // portalRoom.since of the call that you left

	// Guarded by Hub.mu: how it ends, decided once.
	leaving, taken bool
}

// keepCall shows the group call that you hung up as running for as long as the others are in
// it, so that the room offers to join it, and reports whether it does: the bot joins the
// room's call again, with a membership alone. It runs before pr's call leaves the room and
// takes that call's place, so the room's call never ends: Element Web would show it as ended
// for good. Not after a lost connection: your client may rejoin by itself, without a ring,
// which nothing would tell from your join then (awaitPress).
func (h *Hub) keepCall(pr *portalRoom, video bridge.VideoMode, out bridge.Outcome) bool {
	l, room, log := pr.l, pr.room, pr.log
	sess, ok := l.sess.(GroupSession)
	if !ok || !room.Group || !out.HungUp || pr.call == nil || l.ctx.Err() != nil {
		return false
	}
	ctx, stop := context.WithTimeout(l.ctx, bridge.MaxCallDuration)
	over := sess.GroupCallOver(ctx, room.Peer)
	if over == nil {
		stop()
		return false
	}
	user, device := h.identity(room)
	nobody := func(id.UserID) bool { return false }
	jctx, cancel := context.WithTimeout(ctx, requestTimeout)
	pr.call.HandOver()
	call, unmark, err := h.joinCall(jctx, l, room.ID, user, device, joinOptions{mode: video, callers: nobody, since: pr.since},
		log.With().Str("leg", "kept").Logger())
	cancel()
	if err != nil {
		stop()
		log.Warn().Err(logid.MaskError(err)).Msg("showing the group call that goes on failed: the room shows it as ended")
		h.endHandedOver(marker{Room: room.ID, User: user, Device: device}, log)
		return false
	}
	log.Info().Msg("the group call goes on without you: the room keeps showing it")
	k := &keptCall{stop: stop, done: make(chan struct{}), unmark: unmark, since: pr.since}
	h.mu.Lock()
	h.kept[room.ID] = k
	h.mu.Unlock()
	pr.kept = true
	l.wg.Add(1) // the caller still holds one
	go func() {
		defer l.wg.Done()
		defer close(k.done)
		defer func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			delete(h.kept, room.ID)
		}()
		defer guard.Recover(log, nil)
		defer stop()
		why := "the group call is over"
		select {
		case <-over:
		case <-ctx.Done():
			why = "the group call is not shown any more"
		}
		h.mu.Lock()
		k.leaving = !k.taken
		h.mu.Unlock()
		if !k.leaving {
			call.HandOver()
			call.Hangup("the next call takes over")
			return
		}
		call.Hangup(why)
		unmark()
		log.Info().Str("why", why).Msg("the bot left the room's call")
	}()
	return true
}

// takeKept ends room's kept call, if there is one, for a call of ours that joins there next,
// in its place: the membership stays for that join. If the join fails, the caller clears it
// (endHandedOver); either way it then drops the marker. nil: none, or it has just left.
func (h *Hub) takeKept(room id.RoomID) *keptCall {
	h.mu.Lock()
	k := h.kept[room]
	if k == nil {
		h.mu.Unlock()
		return nil
	}
	k.taken = !k.leaving
	h.mu.Unlock()
	k.stop()
	<-k.done
	if !k.taken {
		return nil
	}
	return k
}

// endHandedOver ends the membership m that was handed over to a call which then failed to join.
func (h *Hub) endHandedOver(m marker, log zerolog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	if _, err := h.clearMembership(ctx, m); err != nil {
		log.Warn().Err(logid.MaskError(err)).Msg("leaving the room's call failed: the room shows it until the membership expires")
	}
}
